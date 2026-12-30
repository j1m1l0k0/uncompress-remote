use std::{fs, io::Cursor, path::PathBuf};

use tar::{Archive, Builder, Header};
use unrar_remote::{ExtractOptions, extract_archive};

#[test]
fn tar_created_with_dot_directory_extracts() {
    let root = std::env::temp_dir().join(format!("urr-tar-dot-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let archive = root.join("dot.tar");
    let out = root.join("out");

    {
        let mut builder = Builder::new(fs::File::create(&archive).unwrap());
        let mut dir = Header::new_gnu();
        dir.set_entry_type(tar::EntryType::Directory);
        dir.set_size(0);
        dir.set_mode(0o755);
        dir.set_cksum();
        builder.append_data(&mut dir, "./", Cursor::new(b"")).unwrap();

        let mut file = Header::new_gnu();
        file.set_size(5);
        file.set_mode(0o644);
        file.set_cksum();
        builder
            .append_data(&mut file, "./hello.txt", Cursor::new(b"hello"))
            .unwrap();
        builder.finish().unwrap();
    }
    // Confirma que o TAR de fato contém a entrada "./".
    let entries: Vec<String> = Archive::new(fs::File::open(&archive).unwrap())
        .entries()
        .unwrap()
        .map(|e| e.unwrap().path().unwrap().display().to_string())
        .collect();
    assert!(entries.contains(&"./".to_string()), "{entries:?}");

    let report = extract_archive(
        &archive,
        &ExtractOptions {
            output_dir: PathBuf::from(&out),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(report.files_extracted, 1);
    assert_eq!(fs::read(out.join("hello.txt")).unwrap(), b"hello");
    let _ = fs::remove_dir_all(&root);
}
