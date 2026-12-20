// `import std.x`: the standard library, embedded so resolution needs no
// python install. `tests/parsing/test_rust_concepts.py` holds these to `trilogy/std`.

pub fn source(name: &str) -> Option<&'static str> {
    Some(match name {
        "bytes" => include_str!("std/bytes.preql"),
        "chart" => include_str!("std/chart.preql"),
        "cloud" => include_str!("std/cloud.preql"),
        "collection" => include_str!("std/collection.preql"),
        "color" => include_str!("std/color.preql"),
        "currency" => include_str!("std/currency.preql"),
        "date" => include_str!("std/date.preql"),
        "display" => include_str!("std/display.preql"),
        "geography" => include_str!("std/geography.preql"),
        "metric" => include_str!("std/metric.preql"),
        "money" => include_str!("std/money.preql"),
        "net" => include_str!("std/net.preql"),
        "ranking" => include_str!("std/ranking.preql"),
        "report" => include_str!("std/report.preql"),
        "semantic" => include_str!("std/semantic.preql"),
        _ => return None,
    })
}
