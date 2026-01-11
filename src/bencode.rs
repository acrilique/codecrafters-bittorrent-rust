use crate::BitTorrentError;

use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone)]
pub enum BencodeValue {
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

pub fn encode_bencode(value: &BencodeValue) -> Vec<u8> {
    match value {
        BencodeValue::ByteString(v) => encode_string(v),
        BencodeValue::Integer(v) => encode_int(*v),
        BencodeValue::List(v) => encode_list(v),
        BencodeValue::Dictionary(v) => encode_dict(v),
    }
}

fn encode_int(int: i64) -> Vec<u8> {
    format!("i{}e", int).into_bytes()
}

fn encode_string(string: &[u8]) -> Vec<u8> {
    let mut result: Vec<u8> = vec![];
    result.extend_from_slice(format!("{}:", string.len()).as_bytes());
    result.extend_from_slice(string);
    result
}

fn encode_list(list: &[BencodeValue]) -> Vec<u8> {
    let mut result: Vec<u8> = vec![];
    result.push(b'l');
    for element in list {
        result.append(&mut encode_bencode(element));
    }
    result.push(b'e');
    result
}

fn encode_dict(dict: &BTreeMap<Vec<u8>, BencodeValue>) -> Vec<u8> {
    let mut result: Vec<u8> = vec![];
    result.push(b'd');
    for (key, value) in dict {
        result.append(&mut encode_string(key.as_slice()));
        result.append(&mut encode_bencode(value));
    }
    result.push(b'e');
    result
}

pub fn decode_bencode(encoded_value: &mut &[u8]) -> Result<BencodeValue, BitTorrentError> {
    let first_char = *encoded_value
        .first()
        .ok_or(BitTorrentError::UnexpectedEof)?;

    match first_char {
        b'i' => decode_int(encoded_value),
        b'l' => decode_list(encoded_value),
        b'd' => decode_dict(encoded_value),
        b'0'..=b'9' => decode_string(encoded_value),
        _ => Err(BitTorrentError::ParseError),
    }
}

fn decode_int(encoded_value: &mut &[u8]) -> Result<BencodeValue, BitTorrentError> {
    *encoded_value = &encoded_value[1..]; // skip 'i'

    let end_index = encoded_value
        .iter()
        .position(|&v| v == b'e')
        .ok_or(BitTorrentError::UnexpectedEof)?;

    let num_str =
        str::from_utf8(&encoded_value[..end_index]).map_err(|_| BitTorrentError::ParseError)?;

    let number = num_str
        .parse::<i64>()
        .map_err(|_| BitTorrentError::ParseError)?;

    *encoded_value = &encoded_value[end_index + 1..]; // skip 'e'
    Ok(BencodeValue::Integer(number))
}

fn decode_string(encoded_value: &mut &[u8]) -> Result<BencodeValue, BitTorrentError> {
    let colon_index = encoded_value
        .iter()
        .position(|&v| v == b':')
        .ok_or(BitTorrentError::UnexpectedEof)?;

    let len_str =
        str::from_utf8(&encoded_value[..colon_index]).map_err(|_| BitTorrentError::ParseError)?;

    let length = len_str
        .parse::<usize>()
        .map_err(|_| BitTorrentError::ParseError)?;

    let start_of_data = colon_index + 1;
    let end_of_data = start_of_data + length;

    if encoded_value.len() < end_of_data {
        return Err(BitTorrentError::UnexpectedEof);
    }

    let data = encoded_value[start_of_data..end_of_data].to_vec();
    *encoded_value = &encoded_value[end_of_data..]; // advance past data

    Ok(BencodeValue::ByteString(data))
}

fn decode_list(encoded_value: &mut &[u8]) -> Result<BencodeValue, BitTorrentError> {
    *encoded_value = &encoded_value[1..]; // skip 'l'
    let mut list = Vec::new();

    while let Some(&char) = encoded_value.first() {
        if char == b'e' {
            *encoded_value = &encoded_value[1..]; // skip 'e'
            return Ok(BencodeValue::List(list));
        }
        list.push(decode_bencode(encoded_value)?);
    }

    Err(BitTorrentError::UnexpectedEof)
}

fn decode_dict(encoded_value: &mut &[u8]) -> Result<BencodeValue, BitTorrentError> {
    *encoded_value = &encoded_value[1..]; // skip 'd'
    let mut dict = BTreeMap::new();

    while let Some(&char) = encoded_value.first() {
        if char == b'e' {
            *encoded_value = &encoded_value[1..]; // skip 'e'
            return Ok(BencodeValue::Dictionary(dict));
        }

        // Keys must be strings
        let key = match decode_bencode(encoded_value)? {
            BencodeValue::ByteString(k) => k,
            _ => return Err(BitTorrentError::ParseError),
        };

        let value = decode_bencode(encoded_value)?;
        dict.insert(key, value);
    }

    Err(BitTorrentError::UnexpectedEof)
}
