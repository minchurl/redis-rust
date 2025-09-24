#![allow(unused_imports)]
use std::net::{TcpListener, TcpStream};
use std::io::{BufRead, BufReader, Write};

fn handle_client(stream: TcpStream) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;

    loop {
        let mut line = String::new();

        // read line by line
        let bytes_read = reader.read_line(&mut line)?;
        if bytes_read == 0 {
            // connection end from client.
            break;
        }

        let cmd = line.trim_end();
        println!("received: {:?}", cmd);

        if cmd.eq_ignore_ascii_case("PING") {
            writer.write_all(b"+PONG\r\n")?;
            writer.flush()?;
        }
    }
    todo!()
}
fn main() {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("accepted new connection");
                if let Err(e) = handle_client(stream) {
                    eprintln!("connection error: {}", e);
                }
            }
            Err(e) => {
                eprintln!("listener error: {}", e);
            }
        }
    }
}
