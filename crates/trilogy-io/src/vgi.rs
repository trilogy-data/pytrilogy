//! Serve a source as a pooled VGI worker: `Source::run` under `--vgi`.
//!
//! The twin of `trilogy/io/vgi.py`. DuckDB (haybarn, with the `vgi` extension)
//! attaches the program once and calls `trilogy_source.main.source(args)` per
//! scan, so the function runs in a warm process. `args` is the command line the
//! source would otherwise be launched with, parsed by the same [`Cli`]: the
//! contract does not fork, it is just delivered per call. A program serving
//! several sources still serves one function; `--source` travels in `args`.

use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use arrow::array::{Array, RecordBatch, RecordBatchReader, StructArray};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use clap::Parser;
use vgi::catalog::CatalogModel;
use vgi::function::{ArgSpec, BindParams, BindResponse, FunctionMetadata, ProcessParams};
use vgi::table_function::{TableFunction, TableProducer};
use vgi_rpc::{OutputCollector, RpcError};

use crate::adapters::BatchReader;
use crate::cli::{Cli, Invocation};
use crate::error::{Error, Result, SCRIPT_ERROR_EXIT_CODE};
use crate::{error_report, Program};

/// Matches `trilogy.io.vgi.CATALOG_NAME` / `FUNCTION_NAME`.
pub const CATALOG_NAME: &str = "trilogy_source";
pub const FUNCTION_NAME: &str = "source";
/// Matches `trilogy.io.errors.VGI_FAILURE_MARKER`.
pub const VGI_FAILURE_MARKER: &str = "trilogy-script-failure";

/// The error DuckDB relays, carrying what a one-shot run would have exited with.
fn failure(error: &Error) -> RpcError {
    let payload = serde_json::json!({
        "script": std::env::args().next().unwrap_or_default(),
        "return_code": SCRIPT_ERROR_EXIT_CODE,
        "stderr": error_report(error),
    });
    RpcError::runtime_error(format!("{VGI_FAILURE_MARKER} {payload}"))
}

fn invocation(args: &str, static_args: &[String]) -> Result<Invocation> {
    let argv = shlex::split(args)
        .ok_or_else(|| Error::contract(format!("unparseable source arguments: {args:?}")))?;
    let cli = Cli::try_parse_from(std::iter::once("source".to_string()).chain(argv))
        .map_err(|e| Error::contract(e.to_string()))?;
    let mut invocation = cli.into_invocation(Vec::new())?;
    if invocation.request.args.is_empty() {
        invocation.request.args = static_args.to_vec();
    }
    Ok(invocation)
}

// vgi may be built on another arrow than ours; the C Data Interface is the
// one layout both share, so values cross through it without a copy.
fn vgi_error(error: vgi_arrow::error::ArrowError) -> Error {
    Error::from(arrow::error::ArrowError::ExternalError(Box::new(error)))
}

fn cross_schema(schema: FFI_ArrowSchema) -> vgi_arrow::ffi::FFI_ArrowSchema {
    // SAFETY: both are the C Data Interface's #[repr(C)] ArrowSchema; the
    // release callback travels with it.
    unsafe { std::mem::transmute(schema) }
}

fn plain(schema: &SchemaRef) -> Result<vgi_arrow::datatypes::SchemaRef> {
    let ffi = FFI_ArrowSchema::try_from(&Schema::new(schema.fields().clone()))?;
    vgi_arrow::datatypes::Schema::try_from(&cross_schema(ffi))
        .map(Arc::new)
        .map_err(vgi_error)
}

fn vgi_batch(batch: RecordBatch) -> Result<vgi_arrow::array::RecordBatch> {
    let (array, schema) = arrow::ffi::to_ffi(&StructArray::from(batch).into_data())?;
    // SAFETY: as cross_schema, for the C Data Interface's ArrowArray.
    let array: vgi_arrow::ffi::FFI_ArrowArray =
        unsafe { std::mem::transmute::<FFI_ArrowArray, _>(array) };
    // SAFETY: the pair was exported together just above.
    let data =
        unsafe { vgi_arrow::ffi::from_ffi(array, &cross_schema(schema)) }.map_err(vgi_error)?;
    Ok(vgi_arrow::array::StructArray::from(data).into())
}

struct Served {
    program: Program,
    // Given once, on the worker's own command line ahead of --vgi.
    static_args: Vec<String>,
    // Readers resolved at bind (which needs the schema), claimed by the scan
    // that follows; a list per args because one query may scan a request twice.
    pending: Mutex<HashMap<String, Vec<BatchReader>>>,
}

impl Served {
    fn resolve(&self, args: &str) -> std::result::Result<BatchReader, RpcError> {
        invocation(args, &self.static_args)
            .and_then(|invocation| self.program.resolve(&invocation))
            .map_err(|e| failure(&e))
    }

    fn args(arguments: &vgi::arguments::Arguments) -> String {
        arguments.const_str(0).unwrap_or_default()
    }
}

impl TableFunction for Served {
    fn name(&self) -> &str {
        FUNCTION_NAME
    }

    fn metadata(&self) -> FunctionMetadata {
        FunctionMetadata {
            description: "Run this trilogy source with a contract command line".to_string(),
            projection_pushdown: true,
            ..Default::default()
        }
    }

    fn argument_specs(&self) -> Vec<ArgSpec> {
        vec![ArgSpec::const_arg(
            "args",
            0,
            "varchar",
            "The source's command line, e.g. '--limit 5'",
        )]
    }

    fn on_bind(&self, params: &BindParams) -> vgi_rpc::Result<BindResponse> {
        let args = Self::args(&params.arguments);
        // Binds run one after another; leaving the source's run to the scan
        // lets two scans of one query run at once, in separate workers.
        if let Some(declared) = invocation(&args, &self.static_args)
            .ok()
            .and_then(|invocation| self.program.declared_schema(&invocation))
        {
            return Ok(BindResponse {
                output_schema: plain(&declared).map_err(|e| failure(&e))?,
                opaque_data: Vec::new(),
            });
        }
        let reader = self.resolve(&args)?;
        let output_schema = plain(&reader.schema()).map_err(|e| failure(&e))?;
        self.pending
            .lock()
            .unwrap()
            .entry(args)
            .or_default()
            .push(reader);
        Ok(BindResponse {
            output_schema,
            opaque_data: Vec::new(),
        })
    }

    fn producer(&self, params: &ProcessParams) -> vgi_rpc::Result<Box<dyn TableProducer>> {
        let args = Self::args(&params.arguments);
        let claimed = self
            .pending
            .lock()
            .unwrap()
            .get_mut(&args)
            .filter(|readers| !readers.is_empty())
            .map(|readers| readers.remove(0));
        // Bind ran in another pooled process when nothing is waiting here.
        let reader = match claimed {
            Some(reader) => reader,
            None => self.resolve(&args)?,
        };
        let schema = Arc::new(Schema::new(reader.schema().fields().clone()));
        Ok(Box::new(Scan { reader, schema }))
    }
}

struct Scan {
    reader: BatchReader,
    schema: SchemaRef,
}

impl TableProducer for Scan {
    fn next_batch(
        &mut self,
        _out: &mut OutputCollector,
    ) -> vgi_rpc::Result<Option<vgi_arrow::array::RecordBatch>> {
        match self.reader.next() {
            None => Ok(None),
            Some(batch) => batch
                .and_then(|b| RecordBatch::try_new(self.schema.clone(), b.columns().to_vec()))
                .map_err(Error::from)
                .and_then(vgi_batch)
                .map(Some)
                .map_err(|e| failure(&e)),
        }
    }

    fn resume_supported(&self) -> bool {
        // Served over stdio; HTTP continuation does not apply.
        false
    }
}

pub(crate) fn serve(program: Program, static_args: Vec<String>) -> ExitCode {
    let mut worker = vgi::Worker::new();
    worker.register_table(Served {
        program,
        static_args,
        pending: Mutex::new(HashMap::new()),
    });
    worker.set_catalog(CatalogModel {
        name: CATALOG_NAME.to_string(),
        ..Default::default()
    });
    worker.run();
    ExitCode::SUCCESS
}
