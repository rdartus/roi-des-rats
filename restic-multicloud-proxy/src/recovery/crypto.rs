use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

use anyhow::{Context, bail};
use chacha20poly1305::aead::stream::{DecryptorBE32, EncryptorBE32};
use chacha20poly1305::aead::{KeyInit, Payload};
use chacha20poly1305::XChaCha20Poly1305;
use rand::RngCore;
use rand::rngs::OsRng;

pub const HEADER_MAGIC: &[u8; 4] = b"RMPX";
pub const HEADER_VERSION: u8 = 1;
pub const FLAG_ZSTD: u8 = 0x01;
pub const HEADER_LEN: usize = 29; // 4 magic + 1 ver + 1 flags + 4 key_id + 19 nonce
pub const STREAM_CHUNK_SIZE: usize = 64 * 1024;
const TAG_NEXT: u8 = 0;
const TAG_LAST: u8 = 1;

#[derive(Clone)]
pub struct BackupKeyRing {
    keys: BTreeMap<u32, [u8; 32]>,
}

impl fmt::Debug for BackupKeyRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ids: Vec<u32> = self.keys.keys().copied().collect();
        f.debug_struct("BackupKeyRing")
            .field("key_ids", &ids)
            .finish()
    }
}

impl BackupKeyRing {
    /// Parses `"<key_id>:<64-hex>[,<key_id2>:<64-hex>...]"` from `DB_BACKUP_KEYS`.
    pub fn parse(spec: &str) -> anyhow::Result<Self> {
        let mut keys = BTreeMap::new();
        for part in spec.split(',') {
            let entry = part.trim();
            if entry.is_empty() {
                continue;
            }
            let (id_str, hex_key) = entry
                .split_once(':')
                .with_context(|| format!("invalid DB_BACKUP_KEYS entry (expected key_id:64-hex): '{entry}'"))?;
            let key_id: u32 = id_str
                .trim()
                .parse()
                .with_context(|| format!("invalid key_id '{id_str}' in DB_BACKUP_KEYS"))?;
            let raw = hex::decode(hex_key.trim())
                .with_context(|| format!("invalid hex key for key_id {key_id}"))?;
            if raw.len() != 32 {
                bail!("key_id {key_id}: expected 32 bytes (64 hex chars), got {} bytes", raw.len());
            }
            let mut key = [0u8; 32];
            key.copy_from_slice(&raw);
            if keys.insert(key_id, key).is_some() {
                bail!("duplicate key_id {key_id} in DB_BACKUP_KEYS");
            }
        }
        if keys.is_empty() {
            bail!("DB_BACKUP_KEYS must contain at least one key");
        }
        Ok(Self { keys })
    }

    pub fn from_single(key_id: u32, key: [u8; 32]) -> Self {
        let mut keys = BTreeMap::new();
        keys.insert(key_id, key);
        Self { keys }
    }

    /// Returns the active encryption key (highest `key_id`).
    pub fn active_key(&self) -> (u32, &[u8; 32]) {
        let (&id, key) = self.keys.iter().next_back().expect("BackupKeyRing is non-empty");
        (id, key)
    }

    pub fn get(&self, key_id: u32) -> Option<&[u8; 32]> {
        self.keys.get(&key_id)
    }

    pub fn key_ids(&self) -> Vec<u32> {
        self.keys.keys().copied().collect()
    }
}

fn encode_header(flags: u8, key_id: u32, nonce: &[u8; 19]) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[0..4].copy_from_slice(HEADER_MAGIC);
    header[4] = HEADER_VERSION;
    header[5] = flags;
    header[6..10].copy_from_slice(&key_id.to_be_bytes());
    header[10..29].copy_from_slice(nonce);
    header
}

fn decode_header(header: &[u8; HEADER_LEN]) -> anyhow::Result<(u8, u32, [u8; 19])> {
    if &header[0..4] != HEADER_MAGIC {
        bail!("invalid backup header magic");
    }
    if header[4] != HEADER_VERSION {
        bail!("unsupported backup header version {}", header[4]);
    }
    let flags = header[5];
    let key_id = u32::from_be_bytes([header[6], header[7], header[8], header[9]]);
    let mut nonce = [0u8; 19];
    nonce.copy_from_slice(&header[10..29]);
    Ok((flags, key_id, nonce))
}

fn encrypt_stream_sync<R: Read, W: Write>(
    mut reader: R,
    mut writer: W,
    ring: &BackupKeyRing,
    compress_zstd: bool,
) -> anyhow::Result<u32> {
    let (key_id, key_bytes) = ring.active_key();
    let mut nonce = [0u8; 19];
    OsRng.fill_bytes(&mut nonce);

    let flags = if compress_zstd { FLAG_ZSTD } else { 0 };
    let header = encode_header(flags, key_id, &nonce);
    writer.write_all(&header).context("write encrypted header")?;

    let cipher = XChaCha20Poly1305::new(key_bytes.into());
    let mut encryptor = EncryptorBE32::from_aead(cipher, (&nonce).into());

    let mut plain_reader: Box<dyn Read> = if compress_zstd {
        Box::new(zstd::stream::read::Encoder::new(reader, 3).context("init zstd encoder")?)
    } else {
        Box::new(&mut reader)
    };

    let mut cur_buf = vec![0u8; STREAM_CHUNK_SIZE];
    let mut cur_len = read_chunk(&mut *plain_reader, &mut cur_buf)?;
    let mut next_buf = vec![0u8; STREAM_CHUNK_SIZE];

    if cur_len == 0 {
        let ct = encryptor
            .encrypt_last(Payload { msg: &[], aad: &header })
            .map_err(|e| anyhow::anyhow!("encrypt final empty chunk: {e}"))?;
        write_frame(&mut writer, TAG_LAST, &ct)?;
        writer.flush().context("flush encrypted stream")?;
        return Ok(key_id);
    }

    loop {
        let next_len = read_chunk(&mut *plain_reader, &mut next_buf)?;
        if next_len == 0 {
            let ct = encryptor
                .encrypt_last(Payload { msg: &cur_buf[..cur_len], aad: &header })
                .map_err(|e| anyhow::anyhow!("encrypt final chunk: {e}"))?;
            write_frame(&mut writer, TAG_LAST, &ct)?;
            break;
        } else {
            let ct = encryptor
                .encrypt_next(Payload { msg: &cur_buf[..cur_len], aad: &header })
                .map_err(|e| anyhow::anyhow!("encrypt next chunk: {e}"))?;
            write_frame(&mut writer, TAG_NEXT, &ct)?;
            std::mem::swap(&mut cur_buf, &mut next_buf);
            cur_len = next_len;
        }
    }

    writer.flush().context("flush encrypted stream")?;
    Ok(key_id)
}

fn decrypt_stream_sync<R: Read, W: Write>(
    mut reader: R,
    writer: W,
    ring: &BackupKeyRing,
) -> anyhow::Result<u32> {
    let mut header = [0u8; HEADER_LEN];
    reader.read_exact(&mut header).context("read encrypted header")?;
    let (flags, key_id, nonce) = decode_header(&header)?;
    let key_bytes = ring
        .get(key_id)
        .with_context(|| format!("missing decryption key for key_id {key_id}"))?;

    let cipher = XChaCha20Poly1305::new(key_bytes.into());
    let mut decryptor = Some(DecryptorBE32::from_aead(cipher, (&nonce).into()));

    let use_zstd = (flags & FLAG_ZSTD) != 0;
    let (mut zstd_decoder, mut raw_writer) = if use_zstd {
        (Some(zstd::stream::write::Decoder::new(writer).context("init zstd decoder")?), None)
    } else {
        (None, Some(writer))
    };

    let mut tag_buf = [0u8; 1];
    let mut len_buf = [0u8; 4];

    loop {
        reader.read_exact(&mut tag_buf).context("read chunk tag (truncated stream)")?;
        reader.read_exact(&mut len_buf).context("read chunk length (truncated stream)")?;
        let tag = tag_buf[0];
        let ct_len = u32::from_be_bytes(len_buf) as usize;
        if ct_len > STREAM_CHUNK_SIZE + 1024 {
            bail!("encrypted chunk length {ct_len} exceeds sanity limit");
        }
        let mut ct = vec![0u8; ct_len];
        reader.read_exact(&mut ct).context("read chunk payload (truncated stream)")?;

        let (plain, is_last) = match tag {
            TAG_NEXT => {
                let dec = decryptor.as_mut().expect("decryptor present before TAG_LAST");
                let p = dec
                    .decrypt_next(Payload { msg: &ct, aad: &header })
                    .map_err(|_| anyhow::anyhow!("authentication failed decrypting stream chunk"))?;
                (p, false)
            }
            TAG_LAST => {
                let dec = decryptor.take().expect("decryptor present for TAG_LAST");
                let p = dec
                    .decrypt_last(Payload { msg: &ct, aad: &header })
                    .map_err(|_| anyhow::anyhow!("authentication failed decrypting final chunk"))?;
                (p, true)
            }
            other => bail!("invalid stream chunk tag {other}"),
        };

        if let Some(ref mut dec) = zstd_decoder {
            dec.write_all(&plain).context("zstd decompress chunk")?;
        } else if let Some(ref mut w) = raw_writer {
            w.write_all(&plain).context("write decrypted chunk")?;
        }

        if is_last {
            break;
        }
    }

    // Reject trailing unauthenticated bytes.
    let mut trailing = [0u8; 1];
    if reader.read(&mut trailing).context("check EOF")? != 0 {
        bail!("unexpected trailing bytes after final encrypted chunk");
    }

    if let Some(dec) = zstd_decoder {
        let mut inner = dec.finish().context("finish zstd decoder")?;
        inner.flush().context("flush decompressed output")?;
    } else if let Some(mut w) = raw_writer {
        w.flush().context("flush decrypted output")?;
    }

    Ok(key_id)
}

fn read_chunk(reader: &mut dyn Read, buf: &mut [u8]) -> anyhow::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = reader.read(&mut buf[filled..]).context("read plaintext chunk")?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}

fn write_frame<W: Write>(writer: &mut W, tag: u8, ct: &[u8]) -> anyhow::Result<()> {
    let len = u32::try_from(ct.len()).context("encrypted chunk exceeds u32")?;
    writer.write_all(&[tag]).context("write chunk tag")?;
    writer.write_all(&len.to_be_bytes()).context("write chunk len")?;
    writer.write_all(ct).context("write chunk payload")?;
    Ok(())
}

/// Streams `src` through zstd level 3 and XChaCha20-Poly1305 STREAM (64 KiB chunks) into `dst`.
/// Returns `(key_id_used, encrypted_file_bytes)`.
pub async fn encrypt_zstd_file(src: &Path, dst: &Path, ring: &BackupKeyRing) -> anyhow::Result<(u32, u64)> {
    let src = src.to_path_buf();
    let dst = dst.to_path_buf();
    let ring = ring.clone();
    tokio::task::spawn_blocking(move || {
        let reader = BufReader::with_capacity(STREAM_CHUNK_SIZE, File::open(&src).with_context(|| format!("open {}", src.display()))?);
        let writer = BufWriter::with_capacity(STREAM_CHUNK_SIZE, File::create(&dst).with_context(|| format!("create {}", dst.display()))?);
        let key_id = encrypt_stream_sync(reader, writer, &ring, true)?;
        let enc_bytes = std::fs::metadata(&dst)?.len();
        Ok((key_id, enc_bytes))
    })
    .await
    .context("join encrypt_zstd_file task")?
}

/// Streams `src` through XChaCha20-Poly1305 STREAM decryption and optional zstd decompression into `dst`.
/// Returns the `key_id` recorded in the header.
pub async fn decrypt_zstd_file(src: &Path, dst: &Path, ring: &BackupKeyRing) -> anyhow::Result<u32> {
    let src = src.to_path_buf();
    let dst = dst.to_path_buf();
    let ring = ring.clone();
    tokio::task::spawn_blocking(move || {
        let reader = BufReader::with_capacity(STREAM_CHUNK_SIZE, File::open(&src).with_context(|| format!("open {}", src.display()))?);
        let writer = BufWriter::with_capacity(STREAM_CHUNK_SIZE, File::create(&dst).with_context(|| format!("create {}", dst.display()))?);
        decrypt_stream_sync(reader, writer, &ring)
    })
    .await
    .context("join decrypt_zstd_file task")?
}

pub fn encrypt_bytes(plain: &[u8], compress_zstd: bool, ring: &BackupKeyRing) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(plain.len() + HEADER_LEN + 64);
    encrypt_stream_sync(plain, &mut out, ring, compress_zstd)?;
    Ok(out)
}

pub fn decrypt_bytes(ciphertext: &[u8], ring: &BackupKeyRing) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::new();
    decrypt_stream_sync(ciphertext, &mut out, ring)?;
    Ok(out)
}

pub fn inspect_header(path: &Path) -> anyhow::Result<u32> {
    let mut f = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut header = [0u8; HEADER_LEN];
    f.read_exact(&mut header).context("read encrypted header")?;
    let (_flags, key_id, _nonce) = decode_header(&header)?;
    Ok(key_id)
}
