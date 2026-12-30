use std::{
    fs,
    net::SocketAddr,
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use sha2::{Digest, Sha256};
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::oneshot, task::JoinHandle};
use unrar_remote::{
    ActiveDownload, ServerTracker, load_or_generate_control_hash,
    protocol::CONTROL_HASH_NAME,
    server::serve_on_listener_with_tracker,
};

const BIG_NAME: &str = "big.bin";
const BIG_SIZE: usize = 2 * 1024 * 1024;
const RANGE_END: u64 = 1_048_575;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "urr-resilience-{tag}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

async fn start_server(
    folder: PathBuf,
    tracker: ServerTracker,
) -> (
    SocketAddr,
    oneshot::Sender<()>,
    JoinHandle<unrar_remote::Result<()>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(serve_on_listener_with_tracker(listener, folder, rx, tracker));
    (addr, tx, handle)
}

async fn stop_server(tx: oneshot::Sender<()>, handle: JoinHandle<unrar_remote::Result<()>>) {
    let _ = tx.send(());
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("servidor não encerrou a tempo")
        .unwrap()
        .unwrap();
}

async fn wait_until_tracker_empty(tracker: &ServerTracker, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let snapshot = tracker.snapshot();
        if snapshot.is_empty() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "tracker não limpou as transferências: {snapshot:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn observe_big_download(snapshot: &[ActiveDownload]) -> (bool, bool) {
    match snapshot.iter().find(|d| d.path == BIG_NAME) {
        Some(dl) => {
            assert_eq!(dl.start, 0);
            assert_eq!(dl.end, RANGE_END);
            assert_eq!(dl.expected(), RANGE_END + 1);
            assert_eq!(dl.total, BIG_SIZE as u64);
            (true, dl.sent > 0)
        }
        None => (false, false),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preserves_existing_control_hash_unless_refresh() {
    let dir = temp_dir("preserve");
    let content = b"conteudo original\n";
    fs::write(dir.join("a.txt"), content).unwrap();
    let manifest = dir.join(CONTROL_HASH_NAME);

    let (generated, regenerated) = load_or_generate_control_hash(&dir, false).unwrap();
    assert!(regenerated);
    assert_eq!(generated.entries.len(), 1);
    assert_eq!(generated.entries[0].size, content.len() as u64);
    let original = generated.bytes.clone();
    assert_eq!(fs::read(&manifest).unwrap(), original);

    // Edição manual válida: altera o tamanho declarado, preservando o formato.
    let original_text = String::from_utf8(original.clone()).unwrap();
    let old_size = format!("  {}  ", content.len());
    let edited = original_text.replace(&old_size, "  999  ");
    assert_ne!(edited, original_text, "edição de teste não alterou o manifesto");
    fs::write(&manifest, &edited).unwrap();

    let (loaded, regenerated) = load_or_generate_control_hash(&dir, false).unwrap();
    assert!(!regenerated, "não deve recriar sem refresh");
    assert_eq!(loaded.bytes, edited.as_bytes());
    assert_eq!(loaded.entries[0].size, 999);
    assert_eq!(
        loaded.sha256.as_slice(),
        Sha256::digest(&edited).as_slice()
    );
    assert_eq!(
        fs::read(&manifest).unwrap(),
        edited.as_bytes(),
        "control.hash existente não pode ser sobrescrito sem refresh"
    );

    let (refreshed, regenerated) = load_or_generate_control_hash(&dir, true).unwrap();
    assert!(regenerated, "refresh deve recriar o manifesto");
    assert_eq!(refreshed.bytes, original);
    assert_eq!(refreshed.entries[0].size, content.len() as u64);
    assert_eq!(fs::read(&manifest).unwrap(), original);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_existing_control_hash_is_not_overwritten() {
    let dir = temp_dir("invalid");
    fs::write(dir.join("a.txt"), b"abc").unwrap();
    let manifest = dir.join(CONTROL_HASH_NAME);
    let bad = b"isto-nao-e-um-control.hash-valido\n";
    fs::write(&manifest, bad).unwrap();

    let err = load_or_generate_control_hash(&dir, false);
    assert!(err.is_err(), "manifesto inválido deve retornar Err");
    assert_eq!(
        fs::read(&manifest).unwrap(),
        bad,
        "manifesto inválido não pode ser sobrescrito"
    );

    // Com refresh o arquivo é recuperado.
    let (report, regenerated) = load_or_generate_control_hash(&dir, true).unwrap();
    assert!(regenerated);
    assert_eq!(report.entries.len(), 1);
    assert_eq!(fs::read(&manifest).unwrap(), report.bytes);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tracker_reports_active_download_and_cleans_up() {
    let dir = temp_dir("tracker");
    let big: Vec<u8> = (0..BIG_SIZE).map(|i| (i % 251) as u8).collect();
    fs::write(dir.join(BIG_NAME), &big).unwrap();
    let _ = load_or_generate_control_hash(&dir, false).unwrap();

    let tracker = ServerTracker::new();
    let (addr, tx, handle) = start_server(dir.clone(), tracker.clone()).await;
    let url = format!("http://{addr}");
    let client = reqwest::Client::new();

    let mut resp = client
        .get(format!("{url}/{BIG_NAME}"))
        .header(reqwest::header::RANGE, "bytes=0-1048575")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::PARTIAL_CONTENT);

    let mut saw_entry = false;
    let mut saw_progress = false;
    let (entry, progress) = observe_big_download(&tracker.snapshot());
    saw_entry |= entry;
    saw_progress |= progress;

    let mut received = Vec::new();
    while let Some(chunk) = resp.chunk().await.unwrap() {
        received.extend_from_slice(&chunk);
        let (entry, progress) = observe_big_download(&tracker.snapshot());
        saw_entry |= entry;
        saw_progress |= progress;
    }
    assert_eq!(received.as_slice(), &big[..=(RANGE_END as usize)]);
    assert!(saw_entry, "tracker deveria registrar o download ativo");
    assert!(
        saw_progress,
        "tracker deveria reportar sent > 0 durante o streaming"
    );
    drop(resp);

    wait_until_tracker_empty(&tracker, Duration::from_secs(2)).await;
    stop_server(tx, handle).await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_survives_client_disconnect() {
    let dir = temp_dir("disconnect");
    let big: Vec<u8> = (0..BIG_SIZE).map(|i| (i % 251) as u8).collect();
    fs::write(dir.join(BIG_NAME), &big).unwrap();
    let (report, _) = load_or_generate_control_hash(&dir, false).unwrap();

    let tracker = ServerTracker::new();
    let (addr, tx, handle) = start_server(dir.clone(), tracker.clone()).await;
    let url = format!("http://{addr}");
    let client = reqwest::Client::new();

    // GET incompleto seguido de fechamento abrupto da conexão TCP.
    {
        let mut raw = TcpStream::connect(addr).await.unwrap();
        raw.write_all(b"GET /big.bin HTTP/1.1\r\nHost: 127.0.0.1\r\nRange: bytes=0-")
            .await
            .unwrap();
        let _ = raw.flush().await;
        drop(raw);
    }

    // Range interrompido no meio do streaming (drop do response).
    {
        let mut resp = client
            .get(format!("{url}/{BIG_NAME}"))
            .header(reqwest::header::RANGE, "bytes=0-1048575")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::PARTIAL_CONTENT);
        let _ = resp.chunk().await.unwrap();
        drop(resp);
    }

    // O servidor continua atendendo normalmente após as desconexões.
    let manifest = client
        .get(format!("{url}/{CONTROL_HASH_NAME}"))
        .send()
        .await
        .unwrap();
    assert_eq!(manifest.status(), reqwest::StatusCode::OK);
    assert_eq!(
        manifest.bytes().await.unwrap().as_ref(),
        report.bytes.as_slice()
    );

    let index = client.get(&url).send().await.unwrap();
    assert_eq!(index.status(), reqwest::StatusCode::OK);
    assert!(index.text().await.unwrap().contains(BIG_NAME));

    wait_until_tracker_empty(&tracker, Duration::from_secs(2)).await;
    stop_server(tx, handle).await;
    let _ = fs::remove_dir_all(&dir);
}
