pub fn audit_response(headers: &[(String, String)]) -> Vec<String> {
    let mut warnings = Vec::new();
    let lower_keys: Vec<String> = headers.iter().map(|(k, _)| k.to_lowercase()).collect();

    let required_headers = [
        ("strict-transport-security", "Tiada header HSTS (Strict-Transport-Security)"),
        ("content-security-policy", "Tiada header CSP (Content-Security-Policy)"),
        ("x-frame-options", "Tiada header X-Frame-Options (risiko clickjacking)"),
        ("x-content-type-options", "Tiada header X-Content-Type-Options: nosniff"),
    ];

    for (header, msg) in required_headers {
        if !lower_keys.iter().any(|k| k == header) {
            warnings.push(msg.to_string());
        }
    }

    for (k, v) in headers {
        if k.eq_ignore_ascii_case("set-cookie") {
            let v_lower = v.to_lowercase();
            if !v_lower.contains("httponly") {
                warnings.push("Set-Cookie tidak mempunyai bendera HttpOnly".to_string());
            }
            if !v_lower.contains("secure") {
                warnings.push("Set-Cookie tidak mempunyai bendera Secure".to_string());
            }
        }
    }

    warnings
}
