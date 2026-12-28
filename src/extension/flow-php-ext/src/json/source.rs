//! `Flow\ETL\Adapter\JSON\IO\Extractor\RustJsonOpenSource`: JSON lines or a top-level JSON array read from the stream in `BLOCK`s
//! into native columns, every batch adopted by the configured backend.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use ext_php_rs::binary_slice::BinarySlice;
use ext_php_rs::flags::ClassFlags;
use ext_php_rs::prelude::*;
use ext_php_rs::types::Zval;

use crate::batch_columns::batch_size_of;
use crate::ctx::{call_method, ht_for_each, zval_long, zval_str};
use crate::exception::ext_exception;
use crate::interfaces::json_open_source_ce;
use crate::iterator::RustIterator;
use crate::json::read::JsonReader;
use crate::source::{self, reading, window_start, Fed, Fetched, CHUNK};

const CLASS: &str = "RustJsonOpenSource";

/// One request per read on a remote stream, so a small block costs a round trip each.
const BLOCK: i64 = 8 << 20;

struct Shared {
    stream: Zval,
    reader: RefCell<JsonReader>,
    /// The PHP string of the last read, at first the head the opener read.
    block: RefCell<Zval>,
    /// The bytes of `block` the reader has.
    fed: Cell<usize>,
    /// Where the next read starts.
    offset: Cell<i64>,
}

/// One `batches()` call over the shared reader.
struct JsonFeed {
    shared: Rc<Shared>,
    schema: Zval,
    batch_size: usize,
    inference: Option<Zval>,
    /// The names a record may hold under an inferred schema.
    known: Vec<Vec<u8>>,
}

impl Fed for JsonFeed {
    fn next_batch(&self) -> PhpResult<Option<Fetched>> {
        reading(&self.shared.reader, CLASS)?.next_columns(
            &self.schema,
            self.batch_size,
            self.inference.as_ref(),
            &self.known,
        )
    }

    /// `SourceStream::read()` runs with no borrow held: the stream may call back into the source.
    fn feed(&self) -> PhpResult<bool> {
        let shared = &self.shared;
        let held = shared.block.borrow().zend_str().map_or(0, |block| block.len());

        if shared.fed.get() >= held {
            // frees the old block before the next one is read
            shared.block.take();

            let read = call_method(
                &shared.stream,
                "read",
                &mut [zval_long(BLOCK), zval_long(shared.offset.get())],
            )?;
            let length = read
                .zend_str()
                .ok_or_else(|| ext_exception("flow_php expected SourceStream::read() to return a string"))?
                .len();

            if length == 0 {
                return Ok(false);
            }

            shared.offset.set(shared.offset.get() + length as i64);
            shared.block.replace(read);
            shared.fed.set(0);
        }

        let block = shared.block.borrow();
        let bytes = block.zend_str().map_or(&b""[..], |block| block.as_bytes());
        let end = bytes.len().min(shared.fed.get() + CHUNK as usize);
        reading(&shared.reader, CLASS)?.feed(&bytes[shared.fed.get()..end]);
        shared.fed.set(end);

        Ok(true)
    }

    fn finish(&self) -> PhpResult<()> {
        reading(&self.shared.reader, CLASS)?.finish();

        Ok(())
    }
}

#[php_class]
#[php(
    name = "Flow\\ETL\\Adapter\\JSON\\IO\\Extractor\\RustJsonOpenSource",
    flags = ClassFlags::Final,
    implements(ce = json_open_source_ce, stub = "Flow\\ETL\\Adapter\\JSON\\IO\\Extractor\\JsonOpenSource")
)]
pub struct RustJsonOpenSource {
    shared: Rc<Shared>,
}

#[php_impl]
impl RustJsonOpenSource {
    /// `$head`: the chunk already read at `$offset`; the bytes before it are whitespace after an optional BOM.
    pub fn __construct(
        stream: &Zval,
        lines: bool,
        uri: BinarySlice<u8>,
        head: BinarySlice<u8>,
        offset: i64,
    ) -> PhpResult<Self> {
        Ok(Self {
            shared: Rc::new(Shared {
                stream: stream.shallow_clone(),
                reader: RefCell::new(JsonReader::new(lines, &uri, window_start(stream)?)),
                block: RefCell::new(zval_str(&head)),
                fed: Cell::new(0),
                offset: Cell::new(offset + head.len() as i64),
            }),
        })
    }

    /// `PhpJsonOpenSource::batches()`: `$batchSize` records keyed and ordered by `$schema` at a time, every column
    /// adopted by `$backend`, a batch's corrupted records handed out before its rows.
    pub fn batches(
        &self,
        schema: &Zval,
        batchSize: i64,
        backend: &Zval,
        inference: Option<&Zval>,
        known: Option<&Zval>,
    ) -> PhpResult<RustIterator> {
        let inference = source::inference_of(inference)?;
        let mut names = Vec::new();

        if inference.is_some() {
            let definitions = call_method(
                known.filter(|zv| !zv.is_null()).unwrap_or(schema),
                "definitions",
                &mut [],
            )?;
            let definitions = definitions
                .array()
                .ok_or_else(|| ext_exception("flow_php expected Schema::definitions() to return an array"))?;

            ht_for_each(definitions, |name, index, _| {
                names.push(name.map_or_else(
                    || (index as i64).to_string().into_bytes(),
                    |name| name.as_bytes().to_vec(),
                ));

                Ok(())
            })?;
        }

        let fed = JsonFeed {
            shared: Rc::clone(&self.shared),
            schema: schema.shallow_clone(),
            batch_size: batch_size_of(batchSize, "JSON")?,
            inference,
            known: names,
        };

        source::batches(fed, schema, backend)
    }

    pub fn close(&self) -> PhpResult<()> {
        call_method(&self.shared.stream, "close", &mut [])?;

        Ok(())
    }
}
