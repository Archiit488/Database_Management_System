//use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Write};
//use std::os::unix::io::FromRawFd;

pub struct DiskChannel {
    // We use Box<dyn ...> so ScanOperator doesn't have to worry about the types
    reader: BufReader<Box<dyn Read>>,
    writer: Box<dyn Write>,
}

impl DiskChannel {
    pub fn from_handles(reader: Box<dyn Read>, writer: Box<dyn Write>) -> Self {
        Self {
            reader: BufReader::new(reader),
            writer,
        }
    }

    /// Sends a text command to the simulator
    pub fn send_command(&mut self, cmd: &str) -> io::Result<()> {
        // All commands must end with \n
        writeln!(self.writer, "{}", cmd)?;
        self.writer.flush()?; // CRITICAL: Simulator won't see it without a flush
        Ok(())
    }

    /// Reads a single line response (e.g., for 'get block-size')
    pub fn read_line_response(&mut self) -> io::Result<String> {
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        Ok(line.trim().to_string())
    }

    /// Reads raw binary blocks (e.g., after 'get block')
    pub fn read_raw_bytes(&mut self, len: usize) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; len];
        // read_exact ensures we get the full block data
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }
}