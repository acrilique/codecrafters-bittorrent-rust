use iref::Uri;

pub struct ParsedMagnet {
    pub info_hash: String,
    pub name: Option<String>,
    pub trackers: Vec<String>,
}

pub fn parse_magnet_uri(uri: &str) -> Result<ParsedMagnet, Box<dyn std::error::Error>> {
    let parsed = Uri::new(uri).map_err(|e| e.to_string())?;

    if parsed.scheme().as_str() != "magnet" {
        return Err("URI scheme is not 'magnet'".into());
    }

    let mut info_hash = None;
    let mut name = None;
    let mut trackers = Vec::new();
    for (key, value) in parsed
        .query()
        .ok_or("No query parameters found")?
        .as_str()
        .split('&')
        .map(|pair| {
            let mut split = pair.splitn(2, '=');
            (split.next().unwrap_or(""), split.next())
        })
    {
        match key {
            "xt" => {
                if let Some(v) = value
                    && v.starts_with("urn:btih:")
                {
                    info_hash = Some(v["urn:btih:".len()..].to_string());
                }
            }
            "dn" => {
                if let Some(v) = value {
                    name = Some(v.to_string());
                }
            }
            "tr" => {
                if let Some(v) = value {
                    let decoded = urlencoding::decode(v).unwrap_or(std::borrow::Cow::Borrowed(v));
                    trackers.push(decoded.into_owned());
                }
            }
            _ => {}
        }
    }

    let info_hash = info_hash.ok_or("Missing 'xt' parameter with info hash")?;
    Ok(ParsedMagnet {
        info_hash,
        name,
        trackers,
    })
}
