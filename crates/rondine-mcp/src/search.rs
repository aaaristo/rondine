//! Finds tools by words. No model and no index: a list has at most some thousand tools.

use crate::McpTool;

/// `getPull_requests2` → `get`, `pull`, `requests2`.
fn words(text: &str) -> Vec<String> {
    let (mut all, mut word, mut lower) = (Vec::new(), String::new(), false);
    for c in text.chars() {
        if !c.is_alphanumeric() || (c.is_uppercase() && lower) {
            all.push(std::mem::take(&mut word));
        }
        if c.is_alphanumeric() {
            word.extend(c.to_lowercase());
        }
        lower = c.is_lowercase() || c.is_numeric();
    }
    all.push(word);
    all.retain(|w| w.chars().count() > 1);
    all
}

/// 1 for the same word, less if one is the start of the other: `issue` and `issues`.
fn alike(a: &str, b: &str) -> f64 {
    let (short, long) = if a.len() < b.len() { (a, b) } else { (b, a) };
    match () {
        _ if a == b => 1.0,
        _ if short.chars().count() >= 3 && long.starts_with(short) => 0.6,
        _ => 0.0,
    }
}

/// The words of a tool with their weights.
struct Entry(Vec<(String, f64)>);

impl Entry {
    fn of(server: &str, t: &McpTool) -> Self {
        let inputs = t.input.get("properties").and_then(|p| p.as_object()).into_iter().flat_map(|p| p.keys());
        let mut all: Vec<(String, f64)> = words(&t.name).into_iter().map(|w| (w, 4.0)).collect();
        all.extend(words(server).into_iter().chain(t.title.iter().flat_map(|t| words(t))).map(|w| (w, 2.0)));
        all.extend(words(&t.description).into_iter().chain(inputs.flat_map(|n| words(n))).map(|w| (w, 1.0)));
        Entry(all)
    }
    fn weight(&self, word: &str) -> f64 {
        self.0.iter().map(|(w, weight)| alike(word, w) * weight).fold(0.0, f64::max)
    }
}

/// The positions of the best matches for `query`, the best one first. Words that few tools have count more.
pub(crate) fn find<'a>(query: &str, tools: impl Iterator<Item = (&'a str, &'a McpTool)>, max: usize) -> Vec<usize> {
    let entries: Vec<Entry> = tools.map(|(server, t)| Entry::of(server, t)).collect();
    let mut wanted = words(query);
    wanted.sort();
    wanted.dedup();
    // a query is written by a model, and may be a whole page
    wanted.truncate(50);
    let mut scores = vec![0.0; entries.len()];
    for word in &wanted {
        let weights: Vec<f64> = entries.iter().map(|e| e.weight(word)).collect();
        let having = weights.iter().filter(|w| **w > 0.0).count();
        let rare = (1.0 + entries.len() as f64 / having.max(1) as f64).ln();
        scores.iter_mut().zip(weights).for_each(|(s, w)| *s += w * rare);
    }
    let mut best: Vec<usize> = (0..scores.len()).filter(|i| scores[*i] > 0.0).collect();
    best.sort_by(|a, b| scores[*b].total_cmp(&scores[*a]).then(a.cmp(b)));
    best.truncate(max);
    best
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn splits_names() {
        assert_eq!(words("getPull_requests2 (GitHub API) a, però"), ["get", "pull", "requests2", "git", "hub", "api", "però"]);
        assert_eq!(words("listHTTPRoutes"), ["list", "httproutes"]);
    }

    #[test]
    fn the_best_match_comes_first() {
        let tool = |name: &str, description: &str| McpTool { name: name.into(), title: None, description: description.into(), input: json!({"properties": {"repo": {}}}), read_only: false };
        let all = [
            tool("create_issue", "Creates an issue in a repository"),
            tool("list_issues", "Lists the issues of a repository"),
            tool("merge_pull_request", "Merges a pull request; closes the issues it names"),
            tool("get_file", "Reads a file"),
        ];
        let find = |q: &str| find(q, all.iter().map(|t| ("github", t)), 3).into_iter().map(|i| all[i].name.as_str()).collect::<Vec<_>>();
        assert_eq!(find("create a new issue")[0], "create_issue");
        assert_eq!(find("listIssues")[0], "list_issues");
        assert_eq!(find("merge")[..], ["merge_pull_request"]);
        assert_eq!(find("github").len(), 3);
        assert!(find("weather").is_empty() && find("").is_empty());
    }
}
