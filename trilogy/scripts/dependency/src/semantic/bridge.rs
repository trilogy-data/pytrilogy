// The typing rules as python calls them: datatypes cross as the JSON
// `DataType` serializes to, so `trilogy/core/functions` holds no second copy.

use super::functions::{output_type, CustomType, Kind, Purpose, Val};
use super::types::{DataType, NULL};
use std::collections::HashMap;

/// One argument of a call: its datatype, and what the rules read beyond it.
pub struct BridgeArg {
    pub datatype: String,
    pub literal: bool,
    pub null: bool,
    pub falsy: bool,
    /// A string literal's value, a date part, or a struct field's name.
    pub text: Option<String>,
}

fn value(arg: &BridgeArg) -> Result<Val, String> {
    if arg.null {
        return Ok(Val::new(NULL, Kind::Null, Purpose::Constant));
    }
    let ty: DataType = serde_json::from_str(&arg.datatype).map_err(|e| e.to_string())?;
    let kind = if arg.literal { Kind::Literal } else { Kind::Function("alias") };
    let mut out = Val::new(ty, kind, Purpose::Property);
    out.falsy = arg.falsy;
    out.text = arg.text.clone();
    Ok(out)
}

/// The JSON datatype `op` returns over `args`. `drops` names, for each trait
/// on an argument, the operators its declaration sheds it on.
pub fn function_output_type(
    op: &str,
    args: &[BridgeArg],
    drops: Vec<(String, Vec<String>)>,
) -> Result<String, String> {
    let values = args.iter().map(value).collect::<Result<Vec<Val>, String>>()?;
    let types: HashMap<String, CustomType> = drops
        .into_iter()
        .map(|(name, drop_on)| (name.clone(), CustomType { name, bases: Vec::new(), drop_on }))
        .collect();
    let out = output_type(op, &values, &types)?;
    serde_json::to_string(&out).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arg(datatype: &str) -> BridgeArg {
        BridgeArg {
            datatype: datatype.to_string(),
            literal: false,
            null: false,
            falsy: false,
            text: None,
        }
    }

    #[test]
    fn a_call_is_typed_from_json_arguments() {
        let int = r#"{"kind":"scalar","type":"int"}"#;
        let out = function_output_type("divide", &[arg(int), arg(int)], Vec::new()).unwrap();
        assert_eq!(out, r#"{"kind":"scalar","type":"double"}"#);
    }

    #[test]
    fn a_trait_is_shed_where_its_declaration_says() {
        let usd = r#"{"kind":"trait","type":{"kind":"scalar","type":"float"},"traits":["usd"]}"#;
        let drops = vec![("usd".to_string(), vec!["multiply".to_string()])];
        let out = function_output_type("multiply", &[arg(usd), arg(usd)], drops).unwrap();
        assert_eq!(out, r#"{"kind":"trait","type":{"kind":"scalar","type":"float"},"traits":[]}"#);
    }

    #[test]
    fn an_unknown_operator_is_refused() {
        assert!(function_output_type("nope", &[], Vec::new()).is_err());
    }
}
