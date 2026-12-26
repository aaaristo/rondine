/// Same rules as `rondine::names::validate_resource_name`, checked at compile time.
pub fn validate_resource_name(kind: &str, name: &str) -> Result<(), String> {
    let ok_chars = name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let starts_with_letter = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase());
    if !(3..=40).contains(&name.len()) || !ok_chars || !starts_with_letter || name.ends_with('-') || name.contains("--") {
        return Err(format!(
            "{kind} name `{name}` must be 3-40 characters of [a-z0-9-], start with a letter, \
             and not contain `--` or end with `-`"
        ));
    }
    Ok(())
}

/// Parameter names of a route pattern, or an error message.
pub fn route_params(path: &str) -> Result<Vec<String>, String> {
    if !path.starts_with('/') {
        return Err(format!("route `{path}` must start with `/`"));
    }
    let mut params = Vec::new();
    for seg in path.split('/').skip(1) {
        if let Some(inner) = seg.strip_prefix('{') {
            let name = inner.strip_suffix('}').ok_or_else(|| format!("route `{path}`: unclosed `{{`"))?;
            if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(format!("route `{path}`: bad parameter name `{name}`"));
            }
            if params.iter().any(|p| p == name) {
                return Err(format!("route `{path}`: parameter `{name}` appears twice"));
            }
            params.push(name.to_owned());
        } else if seg.contains('{') || seg.contains('}') {
            return Err(format!("route `{path}`: a parameter must be a whole path segment"));
        }
    }
    Ok(params)
}

pub fn snake_case(ident: &str) -> String {
    let mut out = String::new();
    for (i, c) in ident.chars().enumerate() {
        if c.is_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.extend(c.to_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// Basic shape check of a 5-field cron expression; the full parse happens in the core.
pub fn check_cron(expr: &str) -> Result<(), String> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(format!("cron `{expr}` must have 5 fields: minute hour day month weekday (UTC)"));
    }
    if fields[2] != "*" && fields[4] != "*" {
        return Err(format!(
            "cron `{expr}` restricts both day of month and day of week; that is not portable (AWS cannot express it)"
        ));
    }
    if let Some(bad) = expr.chars().find(|c| !(c.is_ascii_digit() || " */,-".contains(*c))) {
        return Err(format!("cron `{expr}` contains `{bad}`; only numbers, `*`, `/`, `,` and `-` are portable"));
    }
    Ok(())
}
