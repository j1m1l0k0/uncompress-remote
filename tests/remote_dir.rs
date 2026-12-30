use std::{fs, path::PathBuf, time::Duration};

use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use unrar_remote::{
    DownloadOptions, ExtractOptions, TransferKind, download_and_extract, generate_control_hash,
    protocol::CONTROL_HASH_NAME, serve_on_listener,
};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "urr-test-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plain_http_server_and_client_roundtrip() {
    let root = temp_dir("server");
    let shared = root.join("shared");
    let output = root.join("out");
    let cache = root.join("cache");
    fs::create_dir_all(shared.join("sub")).unwrap();
    fs::create_dir_all(&output).unwrap();

    let small = b"arquivo pequeno\n";
    let big: Vec<u8> = (0..(700 * 1024)).map(|i| (i % 251) as u8).collect();
    fs::write(shared.join("a.txt"), small).unwrap();
    fs::write(shared.join("sub/b.bin"), &big).unwrap();
    fs::write(shared.join("empty.dat"), b"").unwrap();

    let report = generate_control_hash(&shared).unwrap();
    assert_eq!(report.entries.len(), 3);
    assert!(shared.join("control.hash").is_file());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}/");
    let (tx, rx) = oneshot::channel::<()>();
    let server = tokio::spawn(serve_on_listener(listener, shared.clone(), rx));

    // HTTP comum: índice e manifesto visíveis no navegador/curl.
    let browser = reqwest::Client::new();
    let index = browser.get(&url).send().await.unwrap();
    assert_eq!(index.status(), 200);
    let html = index.text().await.unwrap();
    assert!(html.contains("a.txt") && html.contains("sub/b.bin"));

    let manifest = browser
        .get(format!("{url}{CONTROL_HASH_NAME}"))
        .send()
        .await
        .unwrap();
    assert_eq!(manifest.status(), 200);
    assert_eq!(manifest.bytes().await.unwrap().as_ref(), report.bytes.as_slice());

    let file = browser.get(format!("{url}sub/b.bin")).send().await.unwrap();
    assert_eq!(file.status(), 200);
    assert_eq!(file.bytes().await.unwrap().as_ref(), big.as_slice());

    // Listagem sem baixar.
    let list = download_and_extract(
        &url,
        &DownloadOptions {
            cache_dir: cache.join("list"),
            quiet: true,
            ..Default::default()
        },
        &ExtractOptions {
            output_dir: output.clone(),
            list_only: true,
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(list.download.kind, TransferKind::Directory);
    assert_eq!(list.report.files.len(), 3);
    assert_eq!(fs::read_dir(&output).unwrap().count(), 0);

    // Download completo de todos os arquivos (pequeno, grande em chunks e vazio).
    let result = download_and_extract(
        &url,
        &DownloadOptions {
            cache_dir: cache.join("full"),
            quiet: true,
            concurrency: 3,
            ..Default::default()
        },
        &ExtractOptions {
            output_dir: output.clone(),
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(result.download.kind, TransferKind::Directory);
    assert_eq!(result.report.files_extracted, 3);
    assert_eq!(result.report.files_skipped, 0);
    assert_eq!(fs::read(output.join("a.txt")).unwrap(), small);
    assert_eq!(fs::read(output.join("sub/b.bin")).unwrap(), big);
    assert_eq!(fs::read(output.join("empty.dat")).unwrap(), b"");
    assert_eq!(
        result.download.sha256,
        hex(&Sha256::digest(&report.bytes))
    );

    let _ = tx.send(());
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let _ = fs::remove_dir_all(&root);
}

/// Arquivos divergentes no destino são sobrescritos a partir do servidor, sem
/// interromper o processamento dos demais arquivos.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupted_existing_files_are_overwritten_without_failing() {
    let root = temp_dir("overwrite");
    let shared = root.join("shared");
    let output = root.join("out");
    let cache = root.join("cache");
    fs::create_dir_all(shared.join("sub")).unwrap();
    fs::create_dir_all(output.join("sub")).unwrap();

    let small = b"arquivo pequeno\n";
    let big: Vec<u8> = (0..(700 * 1024)).map(|i| (i % 251) as u8).collect();
    fs::write(shared.join("a.txt"), small).unwrap();
    fs::write(shared.join("sub/b.bin"), &big).unwrap();
    fs::write(shared.join("empty.dat"), b"").unwrap();
    generate_control_hash(&shared).unwrap();

    // Destino com dois arquivos corrompidos (um com tamanho diferente, outro
    // do mesmo tamanho e somente-leitura) e um arquivo válido que deve ser
    // reaproveitado. Os divergentes precisam ser removidos e recopiados.
    fs::write(output.join("a.txt"), b"conteudo errado e maior").unwrap();
    let mut bad_big = big.clone();
    let mid = bad_big.len() / 2;
    bad_big[mid] ^= 0xFF;
    let big_dest = output.join("sub/b.bin");
    fs::write(&big_dest, &bad_big).unwrap();
    let mut perms = fs::metadata(&big_dest).unwrap().permissions();
    perms.set_readonly(true);
    fs::set_permissions(&big_dest, perms).unwrap();
    fs::write(output.join("empty.dat"), b"").unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}/");
    let (tx, rx) = oneshot::channel::<()>();
    let server = tokio::spawn(serve_on_listener(listener, shared.clone(), rx));

    let result = download_and_extract(
        &url,
        &DownloadOptions {
            cache_dir: cache,
            quiet: true,
            concurrency: 3,
            ..Default::default()
        },
        &ExtractOptions {
            output_dir: output.clone(),
            overwrite: false,
            ..Default::default()
        },
        None,
        None,
    )
    .await
    .unwrap();

    assert_eq!(result.download.kind, TransferKind::Directory);
    assert_eq!(result.report.files_extracted, 2);
    assert_eq!(result.report.files_skipped, 1);
    assert_eq!(fs::read(output.join("a.txt")).unwrap(), small);
    assert_eq!(fs::read(output.join("sub/b.bin")).unwrap(), big);
    assert_eq!(fs::read(output.join("empty.dat")).unwrap(), b"");

    let _ = tx.send(());
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let _ = fs::remove_dir_all(&root);
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
