from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import TypeAlias


class SyntaxNodeKind(str, Enum):
    DOCUMENT = "document"
    BLOCK = "block"
    CONCEPT = "concept"
    SHOW_STATEMENT = "show_statement"
    SELECT_STATEMENT = "select_statement"
    SHOW_CATEGORY = "show_category"
    PARAMETER_DEFAULT = "parameter_default"
    PARAMETER_DECLARATION = "parameter_declaration"
    CONCEPT_DECLARATION = "concept_declaration"
    CONCEPT_PROPERTY_DECLARATION = "concept_property_declaration"
    CONCEPT_DERIVATION = "concept_derivation"
    CONSTANT_DERIVATION = "constant_derivation"
    CONCEPT_LITERAL = "concept_literal"
    DATA_TYPE = "data_type"
    NUMERIC_TYPE = "numeric_type"
    MAP_TYPE = "map_type"
    STRUCT_TYPE = "struct_type"
    STRUCT_COMPONENT = "struct_component"
    STRUCT_LITERAL = "struct_literal"
    LIST_TYPE = "list_type"
    ENUM_TYPE = "enum_type"
    VALIDATED_TYPE = "validated_type"
    RANGE_SPEC = "range_spec"
    CONCEPT_NULLABLE_MODIFIER = "concept_nullable_modifier"
    METADATA = "metadata"
    INT_LITERAL = "int_literal"
    FLOAT_LITERAL = "float_literal"
    SIGNED_INT_LITERAL = "signed_int_literal"
    SIGNED_FLOAT_LITERAL = "signed_float_literal"
    BOOL_LITERAL = "bool_literal"
    NULL_LITERAL = "null_literal"
    STRING_LITERAL = "string_literal"
    ARRAY_LITERAL = "array_literal"
    TUPLE_LITERAL = "tuple_literal"
    MAP_LITERAL = "map_literal"
    LITERAL = "literal"
    PRODUCT_OPERATOR = "product_operator"
    POWER_OPERATOR = "power_operator"
    UNARY_OPERATOR = "unary_operator"
    SUM_OPERATOR = "sum_operator"
    COMPARISON = "comparison"
    BETWEEN_COMPARISON = "between_comparison"
    PARENTHETICAL = "parenthetical"
    PROPERTY_IDENTIFIER = "property_identifier"
    PROPERTY_IDENTIFIER_WILDCARD = "property_identifier_wildcard"
    COMPARISON_ROOT = "comparison_root"
    SUM_CHAIN = "sum_chain"
    PRODUCT_CHAIN = "product_chain"
    ATOM = "atom"
    # Phase 1: import + select + where + order + conditionals
    IMPORT_STATEMENT = "import_statement"
    SELECTIVE_IMPORT_STATEMENT = "selective_import_statement"
    SELF_IMPORT_STATEMENT = "self_import_statement"
    IMPORT_CONCEPTS = "import_concepts"
    SELECT_ITEM = "select_item"
    SELECT_TRANSFORM = "select_transform"
    SELECT_LIST = "select_list"
    SELECT_HIDE_MODIFIER = "select_hide_modifier"
    SELECT_PARTIAL_MODIFIER = "select_partial_modifier"
    WHERE = "where"
    WHERE_SERIES = "where_series"
    HAVING = "having"
    CONDITIONAL = "conditional"
    CONDITION_PARENTHETICAL = "condition_parenthetical"
    ORDER_BY = "order_by"
    ORDER_LIST = "order_list"
    ORDERING = "ordering"
    LIMIT = "limit"
    EXPR_TUPLE = "expr_tuple"
    FROM_CLAUSE = "from_clause"
    # Phase 2: aggregates
    AGGREGATE_FUNCTIONS = "aggregate_functions"
    AGGREGATE_OVER = "aggregate_over"
    AGGREGATE_ALL = "aggregate_all"
    GROUPING_SET = "grouping_set"
    AGGREGATE_BY = "aggregate_by"
    AGGREGATE_PAREN_BY = "aggregate_paren_by"
    # SELECT-level multi-level grouping
    SELECT_GROUPING = "select_grouping"
    SELECT_ROLLUP = "select_rollup"
    SELECT_CUBE = "select_cube"
    SELECT_GROUPING_SETS = "select_grouping_sets"
    COUNT = "count"
    COUNT_DISTINCT = "count_distinct"
    GROUPING = "grouping"
    GROUPING_ID = "grouping_id"
    SUM = "sum"
    AVG = "avg"
    STDDEV = "stddev"
    VARIANCE = "variance"
    MAX = "max"
    MIN = "min"
    ARRAY_AGG = "array_agg"
    BOOL_AND = "bool_and"
    BOOL_OR = "bool_or"
    ANY = "any"
    FGROUP = "fgroup"
    FDISTINCT = "fdistinct"
    OVER_LIST = "over_list"
    EXPR_OVER_LIST = "expr_over_list"
    # Phase 3: merge + cast
    MERGE_STATEMENT = "merge_statement"
    FCAST = "fcast"
    # Phase 4: filter + case + string/utility/math/date/geo/array/map functions
    FILTER_ITEM = "filter_item"
    FCASE = "fcase"
    FCASE_WHEN = "fcase_when"
    FCASE_ELSE = "fcase_else"
    FCASE_SIMPLE = "fcase_simple"
    FCASE_SIMPLE_WHEN = "fcase_simple_when"
    FNOT = "fnot"
    FBOOL = "fbool"
    CONCAT = "concat"
    CONCAT_WS = "concat_ws"
    FGRAIN = "fgrain"
    FCOALESCE = "fcoalesce"
    FGREATEST = "fgreatest"
    FLEAST = "fleast"
    FNULLIF = "fnullif"
    FRECURSE_EDGE = "frecurse_edge"
    LEN = "len"
    UPPER = "upper"
    FLOWER = "flower"
    FSPLIT = "fsplit"
    FSTRPOS = "fstrpos"
    FSUBSTRING = "fsubstring"
    FCONTAINS = "fcontains"
    FTRIM = "ftrim"
    FLTRIM = "fltrim"
    FRTRIM = "frtrim"
    FREPLACE = "freplace"
    FREGEXP_EXTRACT = "fregexp_extract"
    FREGEXP_CONTAINS = "fregexp_contains"
    FREGEXP_REPLACE = "fregexp_replace"
    FHASH = "fhash"
    FHEX = "fhex"
    LIKE = "like"
    ILIKE = "ilike"
    FADD = "fadd"
    FSUB = "fsub"
    FMUL = "fmul"
    FDIV = "fdiv"
    FMOD = "fmod"
    FBIT_AND = "fbit_and"
    FBIT_OR = "fbit_or"
    FBIT_XOR = "fbit_xor"
    FBIT_SHIFT_LEFT = "fbit_shift_left"
    FBIT_SHIFT_RIGHT = "fbit_shift_right"
    FLOG = "flog"
    FROUND = "fround"
    FFLOOR = "ffloor"
    FCEIL = "fceil"
    FABS = "fabs"
    FPRIOR = "fprior"
    FSQRT = "fsqrt"
    FRANDOM = "frandom"
    FDATE = "fdate"
    FDATETIME = "fdatetime"
    FTIMESTAMP = "ftimestamp"
    FSECOND = "fsecond"
    FMINUTE = "fminute"
    FHOUR = "fhour"
    FDAY = "fday"
    FDAY_NAME = "fday_name"
    FDAY_OF_WEEK = "fday_of_week"
    FWEEK = "fweek"
    FMONTH = "fmonth"
    FMONTH_NAME = "fmonth_name"
    FFORMAT_TIME = "fformat_time"
    FPARSE_TIME = "fparse_time"
    FQUARTER = "fquarter"
    FYEAR = "fyear"
    FDATE_TRUNC = "fdate_trunc"
    FDATE_PART = "fdate_part"
    FDATE_ADD = "fdate_add"
    FDATE_SUB = "fdate_sub"
    FDATE_DIFF = "fdate_diff"
    FDATE_SPINE = "fdate_spine"
    FARRAY_SUM = "farray_sum"
    FARRAY_DISTINCT = "farray_distinct"
    FARRAY_TO_STRING = "farray_to_string"
    FARRAY_SORT = "farray_sort"
    FARRAY_TRANSFORM = "farray_transform"
    FARRAY_FILTER = "farray_filter"
    FARRAY_REDUCE = "farray_reduce"
    FGENERATE_ARRAY = "fgenerate_array"
    FMAP_KEYS = "fmap_keys"
    FMAP_VALUES = "fmap_values"
    FGEO_FROM_TEXT = "fgeo_from_text"
    FGEO_POINT = "fgeo_point"
    FGEO_DISTANCE = "fgeo_distance"
    FGEO_CONTAINS = "fgeo_contains"
    FGEO_X = "fgeo_x"
    FGEO_Y = "fgeo_y"
    FGEO_CENTROID = "fgeo_centroid"
    FGEO_TRANSFORM = "fgeo_transform"
    FCURRENT_DATE = "fcurrent_date"
    FCURRENT_DATETIME = "fcurrent_datetime"
    FCURRENT_TIMESTAMP = "fcurrent_timestamp"
    UNNEST = "unnest"
    UNION = "union"
    SUBSELECT = "subselect"
    SUBSELECT_WHERE = "subselect_where"
    SUBSELECT_ORDER = "subselect_order"
    SUBSELECT_LIMIT = "subselect_limit"
    SCALAR_SUBQUERY = "scalar_subquery"
    # Phase 5: window + function definitions
    WINDOW_ITEM = "window_item"
    WINDOW_ITEM_LEGACY = "window_item_legacy"
    WINDOW_ITEM_SQL_NUMBERING = "window_item_sql_numbering"
    WINDOW_ITEM_SQL_NAVIGATION = "window_item_sql_navigation"
    WINDOW_ITEM_SQL_AGGREGATE = "window_item_sql_aggregate"
    WINDOW_ITEM_OVER = "window_item_over"
    WINDOW_ITEM_ORDER = "window_item_order"
    WINDOW_SQL_OVER = "window_sql_over"
    WINDOW_SQL_PARTITION = "window_sql_partition"
    WINDOW_SQL_ORDER = "window_sql_order"
    FUNCTION = "function"
    RAW_FUNCTION = "raw_function"
    TABLE_FUNCTION = "table_function"
    FUNCTION_BINDING_LIST = "function_binding_list"
    FUNCTION_BINDING_ITEM = "function_binding_item"
    FUNCTION_BINDING_TYPE = "function_binding_type"
    FUNCTION_BINDING_DEFAULT = "function_binding_default"
    CUSTOM_FUNCTION = "custom_function"
    TRANSFORM_LAMBDA = "transform_lambda"
    INDEX_ACCESS = "index_access"
    MAP_KEY_ACCESS = "map_key_access"
    ATTR_ACCESS = "attr_access"
    CHAINED_ACCESS = "chained_access"
    OVER_COMPONENT = "over_component"
    # Phase 6: rowset + multi-select + align
    ROWSET_DERIVATION_STATEMENT = "rowset_derivation_statement"
    MULTI_SELECT_STATEMENT = "multi_select_statement"
    JOIN_CLAUSE = "join_clause"
    JOIN_GROUP = "join_group"
    ALIGN_CLAUSE = "align_clause"
    ALIGN_ITEM = "align_item"
    DERIVE_CLAUSE = "derive_clause"
    DERIVE_ITEM = "derive_item"
    # Table-valued functions (relational union/except/intersect)
    TVF_UNION_INVOCATION = "tvf_union_invocation"
    TVF_EXCEPT_INVOCATION = "tvf_except_invocation"
    TVF_INTERSECT_INVOCATION = "tvf_intersect_invocation"
    TVF_ROLLUP_INVOCATION = "tvf_rollup_invocation"
    TVF_CUBE_INVOCATION = "tvf_cube_invocation"
    TVF_GROUPING_SETS_INVOCATION = "tvf_grouping_sets_invocation"
    TVF_SELECT_STATEMENT = "tvf_select_statement"
    TVF_STATEMENT = "tvf_statement"
    TVF_SPREAD = "tvf_spread"
    TVF_OUTPUT = "tvf_output"
    TVF_OUTPUT_ITEM = "tvf_output_item"
    TVF_REL_ARG = "tvf_rel_arg"
    # Phase 7: remaining statements
    DATASOURCE = "datasource"
    PERSIST_STATEMENT = "persist_statement"
    AUTO_PERSIST = "auto_persist"
    FULL_PERSIST = "full_persist"
    PERSIST_PARTITION_CLAUSE = "persist_partition_clause"
    COPY_STATEMENT = "copy_statement"
    COPY_OPTIONS = "copy_options"
    COPY_OPTION = "copy_option"
    CALL_STATEMENT = "call_statement"
    RAWSQL_STATEMENT = "rawsql_statement"
    VALIDATE_STATEMENT = "validate_statement"
    VALIDATE_QUERY_OPTION = "validate_query_option"
    VALIDATE_QUERY_CONFIG = "validate_query_config"
    NATURAL_SELECT_STATEMENT = "natural_select_statement"
    MOCK_STATEMENT = "mock_statement"
    PUBLISH_STATEMENT = "publish_statement"
    CREATE_STATEMENT = "create_statement"
    CREATE_MODIFIER_CLAUSE = "create_modifier_clause"
    TYPE_DECLARATION = "type_declaration"
    TYPE_DROP_CLAUSE = "type_drop_clause"
    CHART_STATEMENT = "chart_statement"
    CHART_COMPONENT = "chart_component"
    CHART_LAYER = "chart_layer"
    CHART_LAYER_BODY = "chart_layer_body"
    CHART_LAYER_BINDING = "chart_layer_binding"
    CHART_PLACE = "chart_place"
    CHART_BOOL_SETTING = "chart_bool_setting"
    CHART_SCALE_SETTING = "chart_scale_setting"
    PROPERTIES_DECLARATION = "properties_declaration"
    INLINE_PROPERTY = "inline_property"
    INLINE_PROPERTY_LIST = "inline_property_list"
    PROP_IDENT_LIST = "prop_ident_list"
    CONCEPT_ASSIGNMENT = "concept_assignment"
    COLUMN_ASSIGNMENT = "column_assignment"
    COLUMN_ASSIGNMENT_LIST = "column_assignment_list"
    COLUMN_LIST = "column_list"
    GRAIN_CLAUSE = "grain_clause"
    ADDRESS = "address"
    ADDRESS_ARGUMENTS = "address_arguments"
    ADDRESS_ARGUMENT = "address_argument"
    QUERY = "query"
    FILE = "file"
    FILE_PATH_LIST = "file_path_list"
    FILE_CONST_REF = "file_const_ref"
    DATASOURCE_COLUMN_DEF = "datasource_column_def"
    DATASOURCE_COLUMN_LIST = "datasource_column_list"
    DATASOURCE_EXTRA = "datasource_extra"
    RAW_COLUMN_ASSIGNMENT = "raw_column_assignment"
    WHOLE_GRAIN_CLAUSE = "whole_grain_clause"
    DATASOURCE_STATUS_CLAUSE = "datasource_status_clause"
    DATASOURCE_PARTITION_CLAUSE = "datasource_partition_clause"
    DATASOURCE_STORAGE_CLAUSE = "datasource_storage_clause"
    DATASOURCE_STORAGE_ARG = "datasource_storage_arg"
    DATASOURCE_UPDATE_TRIGGER_CLAUSE = "datasource_update_trigger_clause"
    DATASOURCE_REFRESH_CLAUSE = "datasource_refresh_clause"
    DATASOURCE_LAG_CLAUSE = "datasource_lag_clause"
    DATASOURCE_ASSERT_CLAUSE = "datasource_assert_clause"
    DATASOURCE_EXTENDS_CLAUSE = "datasource_extends_clause"


class SyntaxTokenKind(str, Enum):
    COMMENT = "comment"
    IDENTIFIER = "identifier"
    QUOTED_IDENTIFIER = "quoted_identifier"
    STRING_CHARS = "string_chars"
    SINGLE_STRING_CHARS = "single_string_chars"
    DOUBLE_STRING_CHARS = "double_string_chars"
    MULTILINE_STRING = "multiline_string"
    PURPOSE = "purpose"
    AUTO = "auto"
    CONSTANT = "constant"
    PROPERTY = "property"
    UNIQUE = "unique"
    COMPARISON_OPERATOR = "comparison_operator"
    PLUS_OR_MINUS = "plus_or_minus"
    UNARY_MINUS = "unary_minus"
    MULTIPLY_DIVIDE_PERCENT = "multiply_divide_percent"
    POWER_OPERATOR = "power_operator"
    CONCEPTS = "concepts"
    DATASOURCES = "datasources"
    LINE_SEPARATOR = "line_separator"
    INT_LITERAL_PART = "int_literal_part"
    LOGICAL_AND = "logical_and"
    LOGICAL_OR = "logical_or"
    CONDITION_NOT = "condition_not"
    IMPORT_DOT = "import_dot"
    ORDERING_DIRECTION = "ordering_direction"
    NULLS_SORT = "nulls_sort"
    AS = "as"
    ASSIGN = "assign"
    DATE_PART = "date_part"
    DURATION_UNIT = "duration_unit"
    HASH_TYPE = "hash_type"
    WINDOW_TYPE_LEGACY = "window_type_legacy"
    WINDOW_TYPE_SQL_NUMBERING = "window_type_sql_numbering"
    WINDOW_TYPE_SQL_NAVIGATION = "window_type_sql_navigation"
    SELF_IMPORT = "self_import"
    DATASOURCE_STATUS = "datasource_status"
    PUBLISH_ACTION = "publish_action"
    ORDER_IDENTIFIER = "order_identifier"
    CURRENT_DATE = "current_date"
    CURRENT_DATETIME = "current_datetime"
    CURRENT_TIMESTAMP = "current_timestamp"
    SHORTHAND_MODIFIER = "shorthand_modifier"
    JOIN_TYPE = "join_type"
    MERGE_RELATION = "merge_relation"
    WILDCARD_IDENTIFIER = "wildcard_identifier"
    DATASOURCE_PARTIAL = "datasource_partial"
    PERSIST_MODE = "persist_mode"
    FILE_PATH = "file_path"
    F_FILE_PATH = "f_file_path"
    EXEC_PATH = "exec_path"
    F_QUOTED_ADDRESS = "f_quoted_address"
    CHART_TYPE = "chart_type"
    CHART_PLACE_TYPE = "chart_place_type"
    VALIDATE_SCOPE = "validate_scope"
    COPY_TYPE = "copy_type"
    DATASOURCE_ROOT = "datasource_root"
    DATASOURCE_TEMPLATE = "datasource_template"
    DATASOURCE_UPDATE_TRIGGER = "datasource_update_trigger"


LARK_NODE_KIND: dict[str, SyntaxNodeKind] = {
    "start": SyntaxNodeKind.DOCUMENT,
    "block": SyntaxNodeKind.BLOCK,
    "concept": SyntaxNodeKind.CONCEPT,
    "show_statement": SyntaxNodeKind.SHOW_STATEMENT,
    "select_statement": SyntaxNodeKind.SELECT_STATEMENT,
    "show_category": SyntaxNodeKind.SHOW_CATEGORY,
    "parameter_default": SyntaxNodeKind.PARAMETER_DEFAULT,
    "parameter_declaration": SyntaxNodeKind.PARAMETER_DECLARATION,
    "concept_declaration": SyntaxNodeKind.CONCEPT_DECLARATION,
    "concept_property_declaration": SyntaxNodeKind.CONCEPT_PROPERTY_DECLARATION,
    "concept_derivation": SyntaxNodeKind.CONCEPT_DERIVATION,
    "constant_derivation": SyntaxNodeKind.CONSTANT_DERIVATION,
    "concept_lit": SyntaxNodeKind.CONCEPT_LITERAL,
    "data_type": SyntaxNodeKind.DATA_TYPE,
    "numeric_type": SyntaxNodeKind.NUMERIC_TYPE,
    "map_type": SyntaxNodeKind.MAP_TYPE,
    "struct_type": SyntaxNodeKind.STRUCT_TYPE,
    "struct_component": SyntaxNodeKind.STRUCT_COMPONENT,
    "struct_lit": SyntaxNodeKind.STRUCT_LITERAL,
    "list_type": SyntaxNodeKind.LIST_TYPE,
    "enum_type": SyntaxNodeKind.ENUM_TYPE,
    "validated_type": SyntaxNodeKind.VALIDATED_TYPE,
    "range_spec": SyntaxNodeKind.RANGE_SPEC,
    "concept_nullable_modifier": SyntaxNodeKind.CONCEPT_NULLABLE_MODIFIER,
    "metadata": SyntaxNodeKind.METADATA,
    "int_lit": SyntaxNodeKind.INT_LITERAL,
    "float_lit": SyntaxNodeKind.FLOAT_LITERAL,
    "signed_int_lit": SyntaxNodeKind.SIGNED_INT_LITERAL,
    "signed_float_lit": SyntaxNodeKind.SIGNED_FLOAT_LITERAL,
    "bool_lit": SyntaxNodeKind.BOOL_LITERAL,
    "null_lit": SyntaxNodeKind.NULL_LITERAL,
    "string_lit": SyntaxNodeKind.STRING_LITERAL,
    "array_lit": SyntaxNodeKind.ARRAY_LITERAL,
    "tuple_lit": SyntaxNodeKind.TUPLE_LITERAL,
    "map_lit": SyntaxNodeKind.MAP_LITERAL,
    "literal": SyntaxNodeKind.LITERAL,
    "product_operator": SyntaxNodeKind.PRODUCT_OPERATOR,
    "power_operator": SyntaxNodeKind.POWER_OPERATOR,
    "unary_operator": SyntaxNodeKind.UNARY_OPERATOR,
    "sum_operator": SyntaxNodeKind.SUM_OPERATOR,
    "comparison": SyntaxNodeKind.COMPARISON,
    "between_comparison": SyntaxNodeKind.BETWEEN_COMPARISON,
    "parenthetical": SyntaxNodeKind.PARENTHETICAL,
    "prop_ident": SyntaxNodeKind.PROPERTY_IDENTIFIER,
    "prop_ident_wildcard": SyntaxNodeKind.PROPERTY_IDENTIFIER_WILDCARD,
    "comparison_root": SyntaxNodeKind.COMPARISON_ROOT,
    "sum_chain": SyntaxNodeKind.SUM_CHAIN,
    "product_chain": SyntaxNodeKind.PRODUCT_CHAIN,
    "atom": SyntaxNodeKind.ATOM,
    # Phase 1
    "import_statement": SyntaxNodeKind.IMPORT_STATEMENT,
    "selective_import_statement": SyntaxNodeKind.SELECTIVE_IMPORT_STATEMENT,
    "self_import_statement": SyntaxNodeKind.SELF_IMPORT_STATEMENT,
    "import_concepts": SyntaxNodeKind.IMPORT_CONCEPTS,
    "select_item": SyntaxNodeKind.SELECT_ITEM,
    "select_transform": SyntaxNodeKind.SELECT_TRANSFORM,
    "select_list": SyntaxNodeKind.SELECT_LIST,
    "select_hide_modifier": SyntaxNodeKind.SELECT_HIDE_MODIFIER,
    "select_partial_modifier": SyntaxNodeKind.SELECT_PARTIAL_MODIFIER,
    "where": SyntaxNodeKind.WHERE,
    "where_series": SyntaxNodeKind.WHERE_SERIES,
    "having": SyntaxNodeKind.HAVING,
    "conditional": SyntaxNodeKind.CONDITIONAL,
    "condition_parenthetical": SyntaxNodeKind.CONDITION_PARENTHETICAL,
    "condition_parenthetical_not": SyntaxNodeKind.CONDITION_PARENTHETICAL,
    "order_by": SyntaxNodeKind.ORDER_BY,
    "order_list": SyntaxNodeKind.ORDER_LIST,
    "ordering": SyntaxNodeKind.ORDERING,
    "limit": SyntaxNodeKind.LIMIT,
    "expr_tuple": SyntaxNodeKind.EXPR_TUPLE,
    "from_clause": SyntaxNodeKind.FROM_CLAUSE,
    # Phase 2: aggregates
    "aggregate_functions": SyntaxNodeKind.AGGREGATE_FUNCTIONS,
    "aggregate_over": SyntaxNodeKind.AGGREGATE_OVER,
    "aggregate_all": SyntaxNodeKind.AGGREGATE_ALL,
    "grouping_set": SyntaxNodeKind.GROUPING_SET,
    "aggregate_by": SyntaxNodeKind.AGGREGATE_BY,
    "aggregate_paren_by": SyntaxNodeKind.AGGREGATE_PAREN_BY,
    "select_grouping": SyntaxNodeKind.SELECT_GROUPING,
    "select_rollup": SyntaxNodeKind.SELECT_ROLLUP,
    "select_cube": SyntaxNodeKind.SELECT_CUBE,
    "select_grouping_sets": SyntaxNodeKind.SELECT_GROUPING_SETS,
    "count": SyntaxNodeKind.COUNT,
    "count_distinct": SyntaxNodeKind.COUNT_DISTINCT,
    "grouping": SyntaxNodeKind.GROUPING,
    "grouping_id": SyntaxNodeKind.GROUPING_ID,
    "sum": SyntaxNodeKind.SUM,
    "avg": SyntaxNodeKind.AVG,
    "stddev": SyntaxNodeKind.STDDEV,
    "variance": SyntaxNodeKind.VARIANCE,
    "max": SyntaxNodeKind.MAX,
    "min": SyntaxNodeKind.MIN,
    "array_agg": SyntaxNodeKind.ARRAY_AGG,
    "bool_and": SyntaxNodeKind.BOOL_AND,
    "bool_or": SyntaxNodeKind.BOOL_OR,
    "any": SyntaxNodeKind.ANY,
    "fgroup": SyntaxNodeKind.FGROUP,
    "fdistinct": SyntaxNodeKind.FDISTINCT,
    "over_list": SyntaxNodeKind.OVER_LIST,
    "expr_over_list": SyntaxNodeKind.EXPR_OVER_LIST,
    # Phase 3: merge + cast
    "merge_statement": SyntaxNodeKind.MERGE_STATEMENT,
    "fcast": SyntaxNodeKind.FCAST,
    # Phase 4: filter + case + functions
    "filter_item": SyntaxNodeKind.FILTER_ITEM,
    "fcase": SyntaxNodeKind.FCASE,
    "fcase_when": SyntaxNodeKind.FCASE_WHEN,
    "fcase_else": SyntaxNodeKind.FCASE_ELSE,
    "fcase_simple": SyntaxNodeKind.FCASE_SIMPLE,
    "fcase_simple_when": SyntaxNodeKind.FCASE_SIMPLE_WHEN,
    "fnot": SyntaxNodeKind.FNOT,
    "fbool": SyntaxNodeKind.FBOOL,
    "concat": SyntaxNodeKind.CONCAT,
    "concat_ws": SyntaxNodeKind.CONCAT_WS,
    "fgrain": SyntaxNodeKind.FGRAIN,
    "fcoalesce": SyntaxNodeKind.FCOALESCE,
    "fgreatest": SyntaxNodeKind.FGREATEST,
    "fleast": SyntaxNodeKind.FLEAST,
    "fnullif": SyntaxNodeKind.FNULLIF,
    "frecurse_edge": SyntaxNodeKind.FRECURSE_EDGE,
    "len": SyntaxNodeKind.LEN,
    "upper": SyntaxNodeKind.UPPER,
    "flower": SyntaxNodeKind.FLOWER,
    "fsplit": SyntaxNodeKind.FSPLIT,
    "fstrpos": SyntaxNodeKind.FSTRPOS,
    "fsubstring": SyntaxNodeKind.FSUBSTRING,
    "fcontains": SyntaxNodeKind.FCONTAINS,
    "ftrim": SyntaxNodeKind.FTRIM,
    "fltrim": SyntaxNodeKind.FLTRIM,
    "frtrim": SyntaxNodeKind.FRTRIM,
    "freplace": SyntaxNodeKind.FREPLACE,
    "fregexp_extract": SyntaxNodeKind.FREGEXP_EXTRACT,
    "fregexp_contains": SyntaxNodeKind.FREGEXP_CONTAINS,
    "fregexp_replace": SyntaxNodeKind.FREGEXP_REPLACE,
    "fhash": SyntaxNodeKind.FHASH,
    "fhex": SyntaxNodeKind.FHEX,
    "like": SyntaxNodeKind.LIKE,
    "ilike": SyntaxNodeKind.ILIKE,
    "fadd": SyntaxNodeKind.FADD,
    "fsub": SyntaxNodeKind.FSUB,
    "fmul": SyntaxNodeKind.FMUL,
    "fdiv": SyntaxNodeKind.FDIV,
    "fmod": SyntaxNodeKind.FMOD,
    "fbit_and": SyntaxNodeKind.FBIT_AND,
    "fbit_or": SyntaxNodeKind.FBIT_OR,
    "fbit_xor": SyntaxNodeKind.FBIT_XOR,
    "fbit_shift_left": SyntaxNodeKind.FBIT_SHIFT_LEFT,
    "fbit_shift_right": SyntaxNodeKind.FBIT_SHIFT_RIGHT,
    "flog": SyntaxNodeKind.FLOG,
    "fround": SyntaxNodeKind.FROUND,
    "ffloor": SyntaxNodeKind.FFLOOR,
    "fceil": SyntaxNodeKind.FCEIL,
    "fabs": SyntaxNodeKind.FABS,
    "fprior": SyntaxNodeKind.FPRIOR,
    "fsqrt": SyntaxNodeKind.FSQRT,
    "frandom": SyntaxNodeKind.FRANDOM,
    "fdate": SyntaxNodeKind.FDATE,
    "fdatetime": SyntaxNodeKind.FDATETIME,
    "ftimestamp": SyntaxNodeKind.FTIMESTAMP,
    "fsecond": SyntaxNodeKind.FSECOND,
    "fminute": SyntaxNodeKind.FMINUTE,
    "fhour": SyntaxNodeKind.FHOUR,
    "fday": SyntaxNodeKind.FDAY,
    "fday_name": SyntaxNodeKind.FDAY_NAME,
    "fday_of_week": SyntaxNodeKind.FDAY_OF_WEEK,
    "fweek": SyntaxNodeKind.FWEEK,
    "fmonth": SyntaxNodeKind.FMONTH,
    "fmonth_name": SyntaxNodeKind.FMONTH_NAME,
    "fformat_time": SyntaxNodeKind.FFORMAT_TIME,
    "fparse_time": SyntaxNodeKind.FPARSE_TIME,
    "fquarter": SyntaxNodeKind.FQUARTER,
    "fyear": SyntaxNodeKind.FYEAR,
    "fdate_trunc": SyntaxNodeKind.FDATE_TRUNC,
    "fdate_part": SyntaxNodeKind.FDATE_PART,
    "fdate_add": SyntaxNodeKind.FDATE_ADD,
    "fdate_sub": SyntaxNodeKind.FDATE_SUB,
    "fdate_diff": SyntaxNodeKind.FDATE_DIFF,
    "fdate_spine": SyntaxNodeKind.FDATE_SPINE,
    "farray_sum": SyntaxNodeKind.FARRAY_SUM,
    "farray_distinct": SyntaxNodeKind.FARRAY_DISTINCT,
    "farray_to_string": SyntaxNodeKind.FARRAY_TO_STRING,
    "farray_sort": SyntaxNodeKind.FARRAY_SORT,
    "farray_transform": SyntaxNodeKind.FARRAY_TRANSFORM,
    "farray_filter": SyntaxNodeKind.FARRAY_FILTER,
    "farray_reduce": SyntaxNodeKind.FARRAY_REDUCE,
    "fgenerate_array": SyntaxNodeKind.FGENERATE_ARRAY,
    "fmap_keys": SyntaxNodeKind.FMAP_KEYS,
    "fmap_values": SyntaxNodeKind.FMAP_VALUES,
    "fgeo_from_text": SyntaxNodeKind.FGEO_FROM_TEXT,
    "fgeo_point": SyntaxNodeKind.FGEO_POINT,
    "fgeo_distance": SyntaxNodeKind.FGEO_DISTANCE,
    "fgeo_contains": SyntaxNodeKind.FGEO_CONTAINS,
    "fgeo_x": SyntaxNodeKind.FGEO_X,
    "fgeo_y": SyntaxNodeKind.FGEO_Y,
    "fgeo_centroid": SyntaxNodeKind.FGEO_CENTROID,
    "fgeo_transform": SyntaxNodeKind.FGEO_TRANSFORM,
    "fcurrent_date": SyntaxNodeKind.FCURRENT_DATE,
    "fcurrent_datetime": SyntaxNodeKind.FCURRENT_DATETIME,
    "fcurrent_timestamp": SyntaxNodeKind.FCURRENT_TIMESTAMP,
    "unnest": SyntaxNodeKind.UNNEST,
    "union": SyntaxNodeKind.UNION,
    "subselect": SyntaxNodeKind.SUBSELECT,
    "subselect_where": SyntaxNodeKind.SUBSELECT_WHERE,
    "subselect_order": SyntaxNodeKind.SUBSELECT_ORDER,
    "subselect_limit": SyntaxNodeKind.SUBSELECT_LIMIT,
    "scalar_subquery": SyntaxNodeKind.SCALAR_SUBQUERY,
    # Phase 5: window + function definitions
    "window_item": SyntaxNodeKind.WINDOW_ITEM,
    "window_item_legacy": SyntaxNodeKind.WINDOW_ITEM_LEGACY,
    "window_item_sql_numbering": SyntaxNodeKind.WINDOW_ITEM_SQL_NUMBERING,
    "window_item_sql_navigation": SyntaxNodeKind.WINDOW_ITEM_SQL_NAVIGATION,
    "window_item_sql_aggregate": SyntaxNodeKind.WINDOW_ITEM_SQL_AGGREGATE,
    "window_item_over": SyntaxNodeKind.WINDOW_ITEM_OVER,
    "window_item_order": SyntaxNodeKind.WINDOW_ITEM_ORDER,
    "window_sql_over": SyntaxNodeKind.WINDOW_SQL_OVER,
    "window_sql_partition": SyntaxNodeKind.WINDOW_SQL_PARTITION,
    "window_sql_order": SyntaxNodeKind.WINDOW_SQL_ORDER,
    "function": SyntaxNodeKind.FUNCTION,
    "raw_function": SyntaxNodeKind.RAW_FUNCTION,
    "table_function": SyntaxNodeKind.TABLE_FUNCTION,
    "function_binding_list": SyntaxNodeKind.FUNCTION_BINDING_LIST,
    "function_binding_item": SyntaxNodeKind.FUNCTION_BINDING_ITEM,
    "function_binding_type": SyntaxNodeKind.FUNCTION_BINDING_TYPE,
    "function_binding_default": SyntaxNodeKind.FUNCTION_BINDING_DEFAULT,
    "custom_function": SyntaxNodeKind.CUSTOM_FUNCTION,
    "transform_lambda": SyntaxNodeKind.TRANSFORM_LAMBDA,
    "index_access": SyntaxNodeKind.INDEX_ACCESS,
    "map_key_access": SyntaxNodeKind.MAP_KEY_ACCESS,
    "attr_access": SyntaxNodeKind.ATTR_ACCESS,
    "chained_access": SyntaxNodeKind.CHAINED_ACCESS,
    "over_component": SyntaxNodeKind.OVER_COMPONENT,
    # Phase 6: rowset + multi-select
    "rowset_derivation_statement": SyntaxNodeKind.ROWSET_DERIVATION_STATEMENT,
    "multi_select_statement": SyntaxNodeKind.MULTI_SELECT_STATEMENT,
    "join_clause": SyntaxNodeKind.JOIN_CLAUSE,
    "join_group": SyntaxNodeKind.JOIN_GROUP,
    "align_clause": SyntaxNodeKind.ALIGN_CLAUSE,
    "align_item": SyntaxNodeKind.ALIGN_ITEM,
    "derive_clause": SyntaxNodeKind.DERIVE_CLAUSE,
    "derive_item": SyntaxNodeKind.DERIVE_ITEM,
    "tvf_union_invocation": SyntaxNodeKind.TVF_UNION_INVOCATION,
    "tvf_except_invocation": SyntaxNodeKind.TVF_EXCEPT_INVOCATION,
    "tvf_intersect_invocation": SyntaxNodeKind.TVF_INTERSECT_INVOCATION,
    "tvf_rollup_invocation": SyntaxNodeKind.TVF_ROLLUP_INVOCATION,
    "tvf_cube_invocation": SyntaxNodeKind.TVF_CUBE_INVOCATION,
    "tvf_grouping_sets_invocation": SyntaxNodeKind.TVF_GROUPING_SETS_INVOCATION,
    "tvf_select_statement": SyntaxNodeKind.TVF_SELECT_STATEMENT,
    "tvf_statement": SyntaxNodeKind.TVF_STATEMENT,
    "tvf_spread": SyntaxNodeKind.TVF_SPREAD,
    "tvf_output": SyntaxNodeKind.TVF_OUTPUT,
    "tvf_output_item": SyntaxNodeKind.TVF_OUTPUT_ITEM,
    "tvf_rel_arg": SyntaxNodeKind.TVF_REL_ARG,
    # Phase 7: remaining statements
    "inline_property": SyntaxNodeKind.INLINE_PROPERTY,
    "inline_property_list": SyntaxNodeKind.INLINE_PROPERTY_LIST,
    "prop_ident_list": SyntaxNodeKind.PROP_IDENT_LIST,
    "concept_assignment": SyntaxNodeKind.CONCEPT_ASSIGNMENT,
    "column_assignment": SyntaxNodeKind.COLUMN_ASSIGNMENT,
    "column_assignment_list": SyntaxNodeKind.COLUMN_ASSIGNMENT_LIST,
    "column_list": SyntaxNodeKind.COLUMN_LIST,
    "grain_clause": SyntaxNodeKind.GRAIN_CLAUSE,
    "address": SyntaxNodeKind.ADDRESS,
    "address_arguments": SyntaxNodeKind.ADDRESS_ARGUMENTS,
    "address_argument": SyntaxNodeKind.ADDRESS_ARGUMENT,
    "query": SyntaxNodeKind.QUERY,
    "file": SyntaxNodeKind.FILE,
    "file_path_list": SyntaxNodeKind.FILE_PATH_LIST,
    "file_const_ref": SyntaxNodeKind.FILE_CONST_REF,
    "datasource": SyntaxNodeKind.DATASOURCE,
    "persist_statement": SyntaxNodeKind.PERSIST_STATEMENT,
    "auto_persist": SyntaxNodeKind.AUTO_PERSIST,
    "full_persist": SyntaxNodeKind.FULL_PERSIST,
    "persist_partition_clause": SyntaxNodeKind.PERSIST_PARTITION_CLAUSE,
    "copy_statement": SyntaxNodeKind.COPY_STATEMENT,
    "copy_options": SyntaxNodeKind.COPY_OPTIONS,
    "copy_option": SyntaxNodeKind.COPY_OPTION,
    "call_statement": SyntaxNodeKind.CALL_STATEMENT,
    "rawsql_statement": SyntaxNodeKind.RAWSQL_STATEMENT,
    "validate_statement": SyntaxNodeKind.VALIDATE_STATEMENT,
    "validate_query_option": SyntaxNodeKind.VALIDATE_QUERY_OPTION,
    "validate_query_config": SyntaxNodeKind.VALIDATE_QUERY_CONFIG,
    "natural_select_statement": SyntaxNodeKind.NATURAL_SELECT_STATEMENT,
    "mock_statement": SyntaxNodeKind.MOCK_STATEMENT,
    "publish_statement": SyntaxNodeKind.PUBLISH_STATEMENT,
    "create_statement": SyntaxNodeKind.CREATE_STATEMENT,
    "create_modifier_clause": SyntaxNodeKind.CREATE_MODIFIER_CLAUSE,
    "type_declaration": SyntaxNodeKind.TYPE_DECLARATION,
    "type_drop_clause": SyntaxNodeKind.TYPE_DROP_CLAUSE,
    "chart_statement": SyntaxNodeKind.CHART_STATEMENT,
    "chart_component": SyntaxNodeKind.CHART_COMPONENT,
    "chart_layer": SyntaxNodeKind.CHART_LAYER,
    "chart_layer_body": SyntaxNodeKind.CHART_LAYER_BODY,
    "chart_layer_binding": SyntaxNodeKind.CHART_LAYER_BINDING,
    "chart_place": SyntaxNodeKind.CHART_PLACE,
    "chart_bool_setting": SyntaxNodeKind.CHART_BOOL_SETTING,
    "chart_scale_setting": SyntaxNodeKind.CHART_SCALE_SETTING,
    "properties_declaration": SyntaxNodeKind.PROPERTIES_DECLARATION,
    "datasource_column_def": SyntaxNodeKind.DATASOURCE_COLUMN_DEF,
    "datasource_column_list": SyntaxNodeKind.DATASOURCE_COLUMN_LIST,
    "datasource_extra": SyntaxNodeKind.DATASOURCE_EXTRA,
    "raw_column_assignment": SyntaxNodeKind.RAW_COLUMN_ASSIGNMENT,
    "whole_grain_clause": SyntaxNodeKind.WHOLE_GRAIN_CLAUSE,
    "datasource_status_clause": SyntaxNodeKind.DATASOURCE_STATUS_CLAUSE,
    "datasource_partition_clause": SyntaxNodeKind.DATASOURCE_PARTITION_CLAUSE,
    "datasource_storage_clause": SyntaxNodeKind.DATASOURCE_STORAGE_CLAUSE,
    "datasource_storage_arg": SyntaxNodeKind.DATASOURCE_STORAGE_ARG,
    "datasource_update_trigger_clause": SyntaxNodeKind.DATASOURCE_UPDATE_TRIGGER_CLAUSE,
    "datasource_refresh_clause": SyntaxNodeKind.DATASOURCE_REFRESH_CLAUSE,
    "datasource_lag_clause": SyntaxNodeKind.DATASOURCE_LAG_CLAUSE,
    "datasource_assert_clause": SyntaxNodeKind.DATASOURCE_ASSERT_CLAUSE,
    "datasource_extends_clause": SyntaxNodeKind.DATASOURCE_EXTENDS_CLAUSE,
}


LARK_TOKEN_KIND: dict[str, SyntaxTokenKind] = {
    "PARSE_COMMENT": SyntaxTokenKind.COMMENT,
    "IDENTIFIER": SyntaxTokenKind.IDENTIFIER,
    "QUOTED_IDENTIFIER": SyntaxTokenKind.QUOTED_IDENTIFIER,
    "STRING_CHARS": SyntaxTokenKind.STRING_CHARS,
    "SINGLE_STRING_CHARS": SyntaxTokenKind.SINGLE_STRING_CHARS,
    "DOUBLE_STRING_CHARS": SyntaxTokenKind.DOUBLE_STRING_CHARS,
    "MULTILINE_STRING": SyntaxTokenKind.MULTILINE_STRING,
    "PURPOSE": SyntaxTokenKind.PURPOSE,
    "AUTO": SyntaxTokenKind.AUTO,
    "CONST": SyntaxTokenKind.CONSTANT,
    "PROPERTY": SyntaxTokenKind.PROPERTY,
    "UNIQUE": SyntaxTokenKind.UNIQUE,
    "COMPARISON_OPERATOR": SyntaxTokenKind.COMPARISON_OPERATOR,
    "PLUS_OR_MINUS": SyntaxTokenKind.PLUS_OR_MINUS,
    "UNARY_MINUS": SyntaxTokenKind.UNARY_MINUS,
    "MULTIPLY_DIVIDE_PERCENT": SyntaxTokenKind.MULTIPLY_DIVIDE_PERCENT,
    "POWER_OPERATOR": SyntaxTokenKind.POWER_OPERATOR,
    "CONCEPTS": SyntaxTokenKind.CONCEPTS,
    "DATASOURCES": SyntaxTokenKind.DATASOURCES,
    "LINE_SEPARATOR": SyntaxTokenKind.LINE_SEPARATOR,
    "INT_LITERAL_PART": SyntaxTokenKind.INT_LITERAL_PART,
    "LOGICAL_AND": SyntaxTokenKind.LOGICAL_AND,
    "LOGICAL_OR": SyntaxTokenKind.LOGICAL_OR,
    "CONDITION_NOT": SyntaxTokenKind.CONDITION_NOT,
    "IMPORT_DOT": SyntaxTokenKind.IMPORT_DOT,
    "AS": SyntaxTokenKind.AS,
    "_ASSIGN": SyntaxTokenKind.ASSIGN,
    "DATE_PART": SyntaxTokenKind.DATE_PART,
    "DURATION_UNIT": SyntaxTokenKind.DURATION_UNIT,
    "HASH_TYPE": SyntaxTokenKind.HASH_TYPE,
    "WINDOW_TYPE_LEGACY": SyntaxTokenKind.WINDOW_TYPE_LEGACY,
    "WINDOW_TYPE_SQL_NUMBERING": SyntaxTokenKind.WINDOW_TYPE_SQL_NUMBERING,
    "WINDOW_TYPE_SQL_NAVIGATION": SyntaxTokenKind.WINDOW_TYPE_SQL_NAVIGATION,
    "SELF_IMPORT": SyntaxTokenKind.SELF_IMPORT,
    "DATASOURCE_STATUS": SyntaxTokenKind.DATASOURCE_STATUS,
    "PUBLISH_ACTION": SyntaxTokenKind.PUBLISH_ACTION,
    "ORDER_IDENTIFIER": SyntaxTokenKind.ORDER_IDENTIFIER,
    "CURRENT_DATE": SyntaxTokenKind.CURRENT_DATE,
    "CURRENT_DATETIME": SyntaxTokenKind.CURRENT_DATETIME,
    "CURRENT_TIMESTAMP": SyntaxTokenKind.CURRENT_TIMESTAMP,
    "SHORTHAND_MODIFIER": SyntaxTokenKind.SHORTHAND_MODIFIER,
    "JOIN_TYPE": SyntaxTokenKind.JOIN_TYPE,
    "MERGE_RELATION": SyntaxTokenKind.MERGE_RELATION,
    "WILDCARD_IDENTIFIER": SyntaxTokenKind.WILDCARD_IDENTIFIER,
    "DATASOURCE_PARTIAL": SyntaxTokenKind.DATASOURCE_PARTIAL,
    "PERSIST_MODE": SyntaxTokenKind.PERSIST_MODE,
    "FILE_PATH": SyntaxTokenKind.FILE_PATH,
    "F_FILE_PATH": SyntaxTokenKind.F_FILE_PATH,
    "EXEC_PATH": SyntaxTokenKind.EXEC_PATH,
    "F_QUOTED_ADDRESS": SyntaxTokenKind.F_QUOTED_ADDRESS,
    "CHART_TYPE": SyntaxTokenKind.CHART_TYPE,
    "CHART_PLACE_TYPE": SyntaxTokenKind.CHART_PLACE_TYPE,
    "VALIDATE_SCOPE": SyntaxTokenKind.VALIDATE_SCOPE,
    "COPY_TYPE": SyntaxTokenKind.COPY_TYPE,
    "DATASOURCE_ROOT": SyntaxTokenKind.DATASOURCE_ROOT,
    "DATASOURCE_TEMPLATE": SyntaxTokenKind.DATASOURCE_TEMPLATE,
    "DATASOURCE_UPDATE_TRIGGER": SyntaxTokenKind.DATASOURCE_UPDATE_TRIGGER,
}


# Position fields (line/column/end_line/end_column/start_pos/end_pos) are
# inlined on SyntaxNode and SyntaxToken below rather than stored on a
# separate SyntaxMeta dataclass. This saves one allocation per element
# during the pest walk — the prior design cost ~1.5k extra allocations per
# parse. The legacy `SyntaxMeta` name is kept as a type alias referring to
# the element itself so downstream consumers (`element.meta.line`) still
# work via the `meta` property defined on each class.


@dataclass(slots=True)
class SyntaxToken:
    name: str
    value: str
    line: int | None = None
    column: int | None = None
    end_line: int | None = None
    end_column: int | None = None
    start_pos: int | None = None
    end_pos: int | None = None
    kind: SyntaxTokenKind | None = None

    @property
    def type(self) -> str:
        return self.name

    @property
    def meta(self) -> SyntaxToken:
        return self

    def __str__(self) -> str:
        return self.value


@dataclass(slots=True)
class SyntaxNode:
    name: str
    # list rather than tuple so the pest fused walker (and any future
    # post-pass) can append late-attached children (e.g. trailing comments
    # appended to a gobbler ancestor after its recursive build returns).
    children: list[SyntaxNode | SyntaxToken]
    line: int | None = None
    column: int | None = None
    end_line: int | None = None
    end_column: int | None = None
    start_pos: int | None = None
    end_pos: int | None = None
    kind: SyntaxNodeKind | None = None

    @property
    def meta(self) -> SyntaxNode:
        return self

    def child_nodes(self, kind: SyntaxNodeKind | None = None) -> list[SyntaxNode]:
        nodes = [child for child in self.children if isinstance(child, SyntaxNode)]
        if kind is None:
            return nodes
        return [child for child in nodes if child.kind == kind]

    def child_tokens(self, kind: SyntaxTokenKind | None = None) -> list[SyntaxToken]:
        tokens = [child for child in self.children if isinstance(child, SyntaxToken)]
        if kind is None:
            return tokens
        return [child for child in tokens if child.kind == kind]

    def first_child_node(self, kind: SyntaxNodeKind | None = None) -> SyntaxNode:
        nodes = self.child_nodes(kind)
        if not nodes:
            expected = kind.value if kind else "node"
            raise _syntax_error(self, f"Expected child '{expected}' node")
        return nodes[0]

    def optional_node(self, kind: SyntaxNodeKind) -> SyntaxNode | None:
        found = self.child_nodes(kind)
        if len(found) > 1:
            raise _syntax_error(found[1], f"Expected at most one '{kind.value}' node")
        return found[0] if found else None

    def optional_token(self, kind: SyntaxTokenKind) -> SyntaxToken | None:
        found = self.child_tokens(kind)
        if len(found) > 1:
            raise _syntax_error(found[1], f"Expected at most one '{kind.value}' token")
        return found[0] if found else None


SyntaxElement: TypeAlias = SyntaxNode | SyntaxToken
# Historical name. Position fields live directly on SyntaxNode/SyntaxToken
# now, so the element IS its own meta via the `meta` property.
SyntaxMeta: TypeAlias = SyntaxElement


def syntax_name(element: SyntaxElement) -> str:
    return element.kind.value if element.kind else element.name


@dataclass(frozen=True)
class SyntaxDocument:
    text: str
    tree: SyntaxNode

    @property
    def forms(self) -> list[SyntaxElement]:
        return list(self.tree.children)


def _syntax_error(syntax: SyntaxElement, message: str) -> Exception:
    from trilogy.parsing.v2.model import HydrationDiagnostic, HydrationError

    return HydrationError(HydrationDiagnostic.from_syntax(message, syntax))
