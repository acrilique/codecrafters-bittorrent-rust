use clap::Parser;
use core::fmt;
use std::collections::HashMap;

#[derive(Debug)]
enum BencodeDecodeError {
    ParseError,
}

impl fmt::Display for BencodeDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            Self::ParseError => write!(f, "not a bencoded value"),
        }
    }
}

enum BencodeValue {
    String(String),
    Integer(i64),
    List(Vec<BencodeValue>),
    Dictionary(HashMap<String, BencodeValue>),
}

impl fmt::Display for BencodeValue {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::String(val) => write!(f, "\"{val}\""),
            Self::Integer(val) => write!(f, "{val}"),
            Self::List(_) => todo!(),
            Self::Dictionary(_) => todo!(),
        }
    }
}

fn decode_bencoded_value(encoded_value: &str) -> Result<BencodeValue, BencodeDecodeError> {
    let first_char = encoded_value.chars().next().unwrap();

    if first_char.is_ascii_digit()
        && let Some(colon_index) = encoded_value.find(':')
        && let Ok(length) = encoded_value[..colon_index].parse::<usize>()
    {
        let string = &encoded_value[colon_index + 1..colon_index + 1 + length];
        return Ok(BencodeValue::String(string.to_string()));
    } else if first_char == 'i'
        && let Some(end_index) = encoded_value.find('e')
        && let Ok(integer) = encoded_value[1..end_index].parse::<i64>()
    {
        return Ok(BencodeValue::Integer(integer));
    }

    Err(BencodeDecodeError::ParseError)
}

#[derive(Parser)]
struct Cli {
    command: String,
    input: String,
}

fn main() {
    let cli = Cli::parse();
    match cli.command.as_str() {
        "decode" => match decode_bencoded_value(&cli.input) {
            Ok(decoded) => println!("{decoded}"),
            Err(e) => eprintln!("Error while decoding: {e}"),
        },
        _ => println!("unknown command: {:?}", cli.command),
    }
}
