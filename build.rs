use std::{
    env, fs,
    path::{Path, PathBuf},
};

fn copy_dir_all(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let dst_path = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_all(&entry.path(), &dst_path)?;
        } else {
            fs::copy(entry.path(), dst_path)?;
        }
    }
    Ok(())
}

fn resolve_target_profile_dir() -> PathBuf {
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR not set"));
    let profile = env::var("PROFILE").unwrap_or_else(|_| "debug".to_string());

    for ancestor in out_dir.ancestors() {
        if ancestor.file_name().and_then(|n| n.to_str()) == Some(profile.as_str()) {
            return ancestor.to_path_buf();
        }
    }

    out_dir
        .ancestors()
        .nth(3)
        .expect("Failed to locate target profile directory")
        .to_path_buf()
}

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let src_web = manifest_dir.join("web");
    let profile_dir = resolve_target_profile_dir();
    let dest_web = profile_dir.join("web");

    println!("cargo:rerun-if-changed=web");
    println!("cargo:rerun-if-changed=build.rs");

    if src_web.exists() {
        if dest_web.exists() {
            let _ = fs::remove_dir_all(&dest_web);
        }
        copy_dir_all(&src_web, &dest_web).expect("Failed to copy web directory to target folder");
    } else {
        println!(
            "cargo:warning=web/ directory not found at {}",
            src_web.display()
        );
    }

    let videos_dir = profile_dir.join("videos");
    fs::create_dir_all(&videos_dir).expect("Failed to create videos directory");

    let folders_json = profile_dir.join("folders.json");
    if !folders_json.exists() {
        let default_config = r#"{
  "folders": [
    "videos"
  ],
  "max_mbps": 10,
  "proxy_above_mb": 25
}
"#;
        fs::write(&folders_json, default_config).expect("Failed to create default folders.json");
    }
}
