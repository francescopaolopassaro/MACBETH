//! The cluster page of the .NET server, the same files (a test keeps the two copies equal).

/// The content type and the text of a page file, by its path.
pub fn file(path: &[&str]) -> Option<(&'static str, &'static str)> {
    macro_rules! files {
        ($($name:literal),*) => {
            match path {
                ["cluster.html"] => Some(("text/html; charset=utf-8", include_str!("../web/cluster.html"))),
                ["dashboard", name] => match *name {
                    $($name => Some((
                        if name.ends_with(".css") { "text/css; charset=utf-8" } else { "application/javascript; charset=utf-8" },
                        include_str!(concat!("../web/dashboard/", $name)),
                    )),)*
                    _ => None,
                },
                _ => None,
            }
        };
    }
    files!(
        "macbeth-cluster.css", "macbeth-cluster.js", "macbeth-dashboard-container.css", "macbeth-dashboard-container.js",
        "macbeth-dashboard-data-views.css", "macbeth-dashboard-data-views.js", "macbeth-dashboard-modern-charts.css",
        "macbeth-dashboard-modern-charts.js", "macbeth-dashboard-widgets.css", "macbeth-dashboard-widgets.js"
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_pages_are_those_of_the_dotnet_server() {
        let ours = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("web");
        let theirs = ours.join("../../../../src/Macbeth.Orchestra/wwwroot");
        if !theirs.exists() {
            return; // the crate was taken out of the repository
        }
        let mut count = 0;
        for folder in ["", "dashboard"] {
            for entry in std::fs::read_dir(theirs.join(folder)).unwrap().flatten().filter(|e| e.path().is_file()) {
                let name = entry.file_name().into_string().unwrap();
                let path: Vec<&str> = [folder, name.as_str()].into_iter().filter(|p| !p.is_empty()).collect();
                let served = super::file(&path).unwrap_or_else(|| panic!("{name} is not served"));
                assert_eq!(served.1, std::fs::read_to_string(entry.path()).unwrap(), "{name} differs: copy it again");
                count += 1;
            }
        }
        assert_eq!(count, 11);
    }
}
