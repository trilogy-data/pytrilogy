MODULE = "trilogy/core/models/environment/environment.py"
RUNTIME = True
GROUPS = [
    (
        "imports",
        "An environment's imports: the import record, the symbols an import\nmerged in, a source environment projected under an alias, and the\nresolvers and config that find an imported file.",
        [
            "Import",
            "ImportedSymbols",
            "NamespaceProjection",
            "build_namespace_projection",
            "BaseImportResolver",
            "FileSystemImportResolver",
            "DictImportResolver",
            "EnvironmentConfig",
        ],
    ),
    (
        "concepts",
        "An environment's concept dictionary: lookup through overlays, namespace\nsuffixes and derived names, and the advice an undefined name gets.",
        [
            "EnvironmentConceptDict",
            "_is_subsequence",
            "_subsequence_gaps",
        ],
    ),
    (
        "identity",
        "What a concept or a datasource declares: its structural signature, and\nthe state a duplicated environment compares against its origin.",
        [
            "concept_structural_signature",
            "datasource_structural_signature",
            "_concept_state",
            "_source_state",
            "_same_state",
            "_model_state",
            "_same_model",
            "DuplicateOrigin",
        ],
    ),
    (
        "cache",
        "Reading an environment's models back from a cache: the type adapters\nand the version a cache is good for.",
        [
            "_concept_adapter",
            "_datasource_adapter",
            "_custom_type_adapter",
            "_concept_ta",
            "_datasource_ta",
            "_custom_type_ta",
            "validate_concepts",
            "get_version",
        ],
    ),
    (
        "lazy",
        "An environment parsed from its file on first read.",
        ["LazyEnvironment"],
    ),
]
