//! Regression tests for [`MyClient::read_packet_from`] fragmentation and bounds.

use std::io::{Read, Result as IoResult};

use anydb_bench::{
  Error,
  clickbench::client::{
    my::{MYSQL_PAYLOAD_MAX, MyClient},
    proto::MAX_FRAME_LEN,
  },
};

struct FrameSpec {
  len: usize,
  seq: u8,
  fill: u8,
}

struct SyntheticFrameReader {
  frames: Vec<FrameSpec>,
  frame_idx: usize,
  offset: usize,
  headers_read: usize,
  payload_bytes_read: usize,
}

impl SyntheticFrameReader {
  fn new(frames: Vec<FrameSpec>) -> Self {
    Self {
      frames,
      frame_idx: 0,
      offset: 0,
      headers_read: 0,
      payload_bytes_read: 0,
    }
  }
}

impl Read for SyntheticFrameReader {
  fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
    if buf.is_empty() || self.frame_idx >= self.frames.len() {
      return Ok(0);
    }
    let spec = &self.frames[self.frame_idx];
    if self.offset < 4 {
      let header = [
        spec.len as u8,
        (spec.len >> 8) as u8,
        (spec.len >> 16) as u8,
        spec.seq,
      ];
      let take = (4 - self.offset).min(buf.len());
      buf[..take].copy_from_slice(&header[self.offset..self.offset + take]);
      self.offset += take;
      if self.offset == 4 {
        self.headers_read += 1;
      }
      if self.offset == 4 + spec.len {
        self.frame_idx += 1;
        self.offset = 0;
      }
      return Ok(take);
    }
    let body_off = self.offset - 4;
    let take = (spec.len - body_off).min(buf.len());
    buf[..take].fill(spec.fill);
    self.offset += take;
    self.payload_bytes_read += take;
    if self.offset == 4 + spec.len {
      self.frame_idx += 1;
      self.offset = 0;
    }
    Ok(take)
  }
}

#[test]
fn read_packet_assembles_multi_frame_and_terminator_packets() {
  let mut empty_reader = SyntheticFrameReader::new(vec![FrameSpec {
    len: 0,
    seq: 2,
    fill: 0,
  }]);
  let (seq, payload) = MyClient::read_packet_from(&mut empty_reader).expect("empty packet");
  assert_eq!(seq, 2);
  assert!(payload.is_empty());

  let mut split_reader = SyntheticFrameReader::new(vec![
    FrameSpec {
      len: MYSQL_PAYLOAD_MAX,
      seq: 3,
      fill: 0xab,
    },
    FrameSpec {
      len: 5,
      seq: 4,
      fill: 0xcd,
    },
  ]);
  let (seq, payload) = MyClient::read_packet_from(&mut split_reader).expect("split packet");
  assert_eq!(seq, 4);
  assert_eq!(payload.len(), MYSQL_PAYLOAD_MAX + 5);
  assert!(payload[..MYSQL_PAYLOAD_MAX].iter().all(|b| *b == 0xab));
  assert_eq!(&payload[MYSQL_PAYLOAD_MAX..], &[0xcd; 5]);

  let mut exact_multiple_reader = SyntheticFrameReader::new(vec![
    FrameSpec {
      len: MYSQL_PAYLOAD_MAX,
      seq: 7,
      fill: 0x11,
    },
    FrameSpec {
      len: 0,
      seq: 8,
      fill: 0,
    },
  ]);
  let (seq, payload) =
    MyClient::read_packet_from(&mut exact_multiple_reader).expect("terminated packet");
  assert_eq!(seq, 8);
  assert_eq!(payload.len(), MYSQL_PAYLOAD_MAX);
  assert!(payload.iter().all(|b| *b == 0x11));
}

#[test]
fn read_packet_enforces_max_frame_len_boundary() {
  let full_cnt = MAX_FRAME_LEN / MYSQL_PAYLOAD_MAX;
  let rem = MAX_FRAME_LEN % MYSQL_PAYLOAD_MAX;

  let mut exact_frames: Vec<FrameSpec> = (0..full_cnt)
    .map(|idx| FrameSpec {
      len: MYSQL_PAYLOAD_MAX,
      seq: idx as u8,
      fill: 0x5a,
    })
    .collect();
  exact_frames.push(FrameSpec {
    len: rem,
    seq: full_cnt as u8,
    fill: 0x5a,
  });
  let mut exact_reader = SyntheticFrameReader::new(exact_frames);
  let (seq, payload) = MyClient::read_packet_from(&mut exact_reader).expect("exact limit packet");
  assert_eq!(seq, full_cnt as u8);
  assert_eq!(payload.len(), MAX_FRAME_LEN);
  assert_eq!(exact_reader.headers_read, full_cnt + 1);
  assert_eq!(exact_reader.payload_bytes_read, MAX_FRAME_LEN);
  drop(payload);

  for bad_tail in [rem + 1, MYSQL_PAYLOAD_MAX] {
    let mut frames: Vec<FrameSpec> = (0..full_cnt)
      .map(|idx| FrameSpec {
        len: MYSQL_PAYLOAD_MAX,
        seq: idx as u8,
        fill: 0x22,
      })
      .collect();
    frames.push(FrameSpec {
      len: bad_tail,
      seq: full_cnt as u8,
      fill: 0x33,
    });
    let mut reader = SyntheticFrameReader::new(frames);
    let err = MyClient::read_packet_from(&mut reader).expect_err("oversized packet must fail");
    assert!(
      matches!(err, Error::Wire(ref msg) if msg.contains("exceeds")),
      "expected Error::Wire for oversized packet, got {err:?}"
    );
    assert_eq!(reader.headers_read, full_cnt + 1);
    assert_eq!(reader.payload_bytes_read, full_cnt * MYSQL_PAYLOAD_MAX);
  }
}
