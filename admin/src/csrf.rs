//! Cross-site request check for state-changing requests (docs/AdminUI.md §2.8). Browsers attach
//! basic-auth credentials and proxy cookies to cross-site requests, so without it a
//! hostile page could trigger an action.
use axum::extract::Request;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::Method;
use axum::http::StatusCode;
use axum::http::header;
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::response::Response;

pub(crate) async fn guard(
    State(public_origin): State<Option<String>>,
    req: Request,
    next: Next,
) -> Response {
    // POST is what the rule names; every other unsafe method is covered too, as it costs nothing.
    let unsafe_method = !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
    if unsafe_method && !allowed(req.headers(), public_origin.as_deref()) {
        return (StatusCode::FORBIDDEN, "cross-site request rejected").into_response();
    }
    next.run(req).await
}

/// 1. `Sec-Fetch-Site` present: only `same-origin` and `none` pass.
/// 2. Else `Origin` present: it must equal the configured `public_origin` exactly.
/// 3. Else (no fetch metadata): reject; scripts must send one of the headers.
///
/// A selected header with repeated values or a comma-joined value is rejected: browsers
/// send one value, and a comma-combined value could match a prefix of the real one.
fn allowed(h: &HeaderMap, public_origin: Option<&str>) -> bool {
    if h.contains_key("sec-fetch-site") {
        return single_value(h, "sec-fetch-site")
            .is_some_and(|site| site == "same-origin" || site == "none");
    }
    let Some(origin) = single_value(h, header::ORIGIN.as_str()) else {
        return false;
    };
    public_origin == Some(origin)
}

fn single_value<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = h.get_all(name).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let value = value.to_str().ok()?;
    (!value.contains(',')).then_some(value)
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderMap;

    use super::allowed;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(*k, v.parse().unwrap());
        }
        h
    }

    #[test]
    fn fetch_metadata_or_exact_public_origin() {
        let public = Some("https://admin.example.com");
        assert!(allowed(
            &headers(&[("sec-fetch-site", "same-origin")]),
            None
        ));
        assert!(allowed(&headers(&[("sec-fetch-site", "none")]), None));
        assert!(!allowed(
            &headers(&[("sec-fetch-site", "cross-site")]),
            None
        ));
        assert!(!allowed(&headers(&[("sec-fetch-site", "same-site")]), None));
        assert!(allowed(
            &headers(&[("origin", "https://admin.example.com")]),
            public
        ));
        assert!(!allowed(
            &headers(&[("origin", "http://admin.example.com")]),
            public
        ));
        assert!(!allowed(
            &headers(&[("origin", "https://admin.example.com")]),
            None
        ));
        assert!(!allowed(
            &headers(&[("origin", "https://evil.example")]),
            public
        ));
        // Fetch metadata wins over Origin.
        assert!(!allowed(
            &headers(&[
                ("sec-fetch-site", "cross-site"),
                ("origin", "https://admin.example.com"),
            ]),
            public
        ));
        assert!(!allowed(&headers(&[]), public));
    }

    #[test]
    fn rejects_repeated_or_comma_joined_selected_headers() {
        let public = Some("https://admin.example.com");
        let same = "same-origin";
        let cross = "cross-site";
        assert!(!allowed(
            &headers(&[("sec-fetch-site", same), ("sec-fetch-site", cross)]),
            None
        ));
        assert!(!allowed(
            &headers(&[("sec-fetch-site", cross), ("sec-fetch-site", same)]),
            None
        ));
        assert!(!allowed(
            &headers(&[("sec-fetch-site", "same-origin,cross-site")]),
            None
        ));
        assert!(!allowed(
            &headers(&[
                ("origin", "https://admin.example.com"),
                ("origin", "https://evil.example"),
            ]),
            public
        ));
        // Origin is not the selected branch when Sec-Fetch-Site is present.
        assert!(allowed(
            &headers(&[
                ("sec-fetch-site", same),
                ("origin", "https://admin.example.com"),
                ("origin", "https://admin.example.com"),
            ]),
            None
        ));
    }
}
