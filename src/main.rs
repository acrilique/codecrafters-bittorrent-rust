use clap::Parser;
use core::fmt;
use std::collections::BTreeMap;

#[derive(Debug)]
enum BitTorrentError {
    ParseError,
    UnexpectedEof,
}

impl fmt::Display for BitTorrentError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            Self::ParseError => write!(f, "not a bencoded value"),
            Self::UnexpectedEof => write!(f, "unexpected end of bencoded string"),
        }
    }
}

enum BencodeValue {
    ByteString(Vec<u8>),
    Integer(i64),
    List(Vec<BencodeValue>),
    Dictionary(BTreeMap<Vec<u8>, BencodeValue>),
}

impl fmt::Display for BencodeValue {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::ByteString(val) => write!(f, "\"{}\"", String::from_utf8_lossy(val)),
            Self::Integer(val) => write!(f, "{val}"),
            Self::List(val) => {
                write!(f, "[")?;
                for (index, item) in val.iter().enumerate() {
                    if index > 0 {
                        write!(f, ",")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, "]")
            }
            Self::Dictionary(val) => {
                write!(f, "{{")?;
                for (index, (key, value)) in val.iter().enumerate() {
                    if index > 0 {
                        write!(f, ",")?;
                    }
                    write!(f, "\"{}\":{value}", String::from_utf8_lossy(key))?;
                }
                write!(f, "}}")
            }
        }
    }
}

fn decode_bencoded_value(encoded_value: &mut &[u8]) -> Result<BencodeValue, BitTorrentError> {
    if let Some(first_char) = encoded_value.first() {
        if first_char.is_ascii_digit()
            && let Some(colon_index) = encoded_value.iter().position(|&v| v == b':')
            && let Ok(string) = str::from_utf8(&encoded_value[..colon_index])
            && let Ok(length) = string.parse::<usize>()
        {
            let required_length = colon_index + 1 + length;
            if encoded_value.len() < required_length {
                return Err(BitTorrentError::UnexpectedEof);
            }
            let result = encoded_value[colon_index + 1..required_length].to_vec();
            *encoded_value = &encoded_value[required_length..];
            return Ok(BencodeValue::ByteString(result));
        } else if *first_char == b'i'
            && let Some(end_index) = encoded_value.iter().position(|&v| v == b'e')
            && let Ok(string) = str::from_utf8(&encoded_value[1..end_index])
            && let Ok(integer) = string.parse::<i64>()
        {
            *encoded_value = &encoded_value[end_index + 1..];
            return Ok(BencodeValue::Integer(integer));
        } else if *first_char == b'l' {
            *encoded_value = &encoded_value[1..]; // advance the 'l'
            let mut result: Vec<BencodeValue> = vec![];
            while let Some(first) = encoded_value.first()
                && *first != b'e'
            {
                match decode_bencoded_value(encoded_value) {
                    Ok(value) => result.push(value),
                    Err(e) => return Err(e),
                }
            }
            *encoded_value = &encoded_value[1..]; // advance the 'e'
            return Ok(BencodeValue::List(result));
        } else if *first_char == b'd' {
            *encoded_value = &encoded_value[1..]; // advance the 'd'
            let mut result: BTreeMap<Vec<u8>, BencodeValue> = BTreeMap::new();

            while let Some(first) = encoded_value.first()
                && *first != b'e'
            {
                let key: Vec<u8>;

                match decode_bencoded_value(encoded_value) {
                    Ok(k) => match k {
                        BencodeValue::ByteString(k) => key = k,
                        _ => return Err(BitTorrentError::ParseError),
                    },
                    Err(e) => return Err(e),
                }

                let value: BencodeValue = decode_bencoded_value(encoded_value)?;
                result.insert(key, value);
            }

            *encoded_value = &encoded_value[1..]; // advance the 'e'
            return Ok(BencodeValue::Dictionary(result));
        }
    }

    Err(BitTorrentError::ParseError)
}

#[derive(Parser)]
struct Cli {
    command: String,
    input: String,
}

fn main() {
    let cli = Cli::parse();
    match cli.command.as_str() {
        "decode" => match decode_bencoded_value(&mut cli.input.as_bytes()) {
            Ok(decoded) => println!("{decoded}"),
            Err(e) => eprintln!("Error while decoding: {e}"),
        },
        _ => println!("unknown command: {:?}", cli.command),
    }
}
