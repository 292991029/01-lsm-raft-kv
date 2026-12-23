use std::fmt::Write;

use super::reduce::{Report, Run};
use super::runner::{Frame, Replica, shown};

// Write JSON directly into a data-only script element. Escape HTML delimiters
// as well as JSON control characters, including in the downloadable case text.
fn quote(value: &str) -> String {
    let mut out = String::from("\"");
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '<' | '>' | '&' | '\0'..='\u{1f}' => write!(out, "\\u{:04x}", ch as u32).unwrap(),
            _ => out.push(ch),
        }
    }
    out.push('"');
    out
}

fn array(items: impl Iterator<Item = String>) -> String {
    format!("[{}]", items.collect::<Vec<_>>().join(","))
}

fn replica(n: &Replica) -> String {
    let rows = n.rows.iter().map(|(k, v)| format!("{}:{}", quote(k), quote(v)))
        .collect::<Vec<_>>().join(",");
    format!(
        r#"{{"id":{},"role":{},"term":{},"last":{},"committed":{},"applied":{},"snapshot":{},"rows":{{{rows}}}}}"#,
        n.id, quote(&n.role), n.term, n.last, n.committed, n.applied, n.snapshot
    )
}

fn frame(f: &Frame) -> String {
    format!(
        r#"{{"time":{},"action":{},"detail":{},"key":{},"failed":{},"split":{},"dropped":{},"delivered":{},"nodes":{}}}"#,
        f.time, quote(&f.action), quote(&f.detail), quote(f.key.as_deref().unwrap_or("")),
        f.failed, f.split.unwrap_or(0), f.dropped, f.delivered, array(f.nodes.iter().map(replica))
    )
}

fn trace(run: &Run) -> String {
    let witness = run.trace.witness.as_ref().map_or_else(|| "null".to_string(), |w| format!(
        r#"{{"reader":{},"local":{},"key":{},"observed":{},"expected":{}}}"#,
        w.reader, w.local, quote(&w.key), quote(shown(w.observed.as_ref())), quote(shown(w.expected.as_ref()))
    ));
    format!(
        r#"{{"tag":{},"local":{},"steps":{},"case":{},"frames":{},"witness":{witness}}}"#,
        quote(run.tag), run.case.local_demo, array(run.original_steps.iter().map(usize::to_string)),
        quote(&run.case.source()), array(run.trace.frames.iter().map(frame))
    )
}

pub fn render(report: &Report) -> String {
    let data = format!(
        r#"{{"seed":"{}","trials":{},"invalid":{},"accepted":{},"runs":{}}}"#,
        report.runs[0].case.seed, report.stats.trials, report.stats.invalid, report.stats.accepted,
        array(report.runs.iter().map(trace))
    );
    include_str!("view.html").replace("<!--REPLAY_DATA-->", &data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::case::{Case, DEMO};
    use crate::reduce::analyze;

    #[test]
    fn html_is_self_contained_and_never_injects_tags() {
        assert_eq!(quote("</script>\n"), r#""\u003c/script\u003e\n""#);
        let html = render(&analyze(&Case::parse(DEMO).unwrap(), true).unwrap());
        assert!(html.contains(r#""tag":"reduced-control""#));
        assert!(!html.contains("<!--REPLAY_DATA-->"));
        assert!(!html.contains("<script src="));
        let published = include_str!("../../../../../故障重放.html");
        assert!(html.replace("\r\n", "\n") == published.replace("\r\n", "\n"),
            "请用 demo --out 重新生成离线示例");
    }
}
