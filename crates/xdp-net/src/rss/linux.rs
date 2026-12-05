use std::{io, sync::Arc};

use super::RssConfig;
use crate::interface::InterfaceQuery;
use crate::protocol::Protocol;

const GET_FIELDS: u32 = 0x29;
const GET_RSS: u32 = 0x46;
const FULL_TUPLE: u64 = 0xf0;
const TOEPLITZ: u8 = 1;
const HEADER_WORDS: usize = 6;

#[repr(C)]
struct HashFields {
    command: u32,
    flow_type: u32,
    fields: u64,
}

pub(super) fn query<P: Protocol>(interface: &str) -> io::Result<RssConfig<P>> {
    let source = Arc::new(InterfaceQuery::open(interface)?);
    let mut config = read::<P>(&source)?;
    config.source = Some(source);
    Ok(config)
}

pub(super) fn read<P: Protocol>(source: &InterfaceQuery) -> io::Result<RssConfig<P>> {
    source.check_identity()?;
    let mut request = source.request();
    let mut fields = HashFields {
        command: GET_FIELDS,
        flow_type: P::FLOW_TYPE,
        fields: 0,
    };
    // GRXFH without FLOW_RSS uses the legacy 16-byte cmd/flow_type/data ABI.
    request.ifr_ifru.ifru_data = std::ptr::from_mut(&mut fields).cast();
    source.ioctl(0x8946, &mut request)?;
    if fields.fields != FULL_TUPLE {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "IPv4 {} RSS fields {:#x} are not the full four-tuple",
                P::NAME,
                fields.fields
            ),
        ));
    }

    // ethtool_rxfh is a 24-byte header, followed by u32 RETA entries and key bytes.
    let mut sizes = [0u32; HEADER_WORDS];
    sizes[0] = GET_RSS;
    request.ifr_ifru.ifru_data = sizes.as_mut_ptr().cast();
    source.ioctl(0x8946, &mut request)?;
    let entries = sizes[2] as usize;
    let key_size = sizes[3] as usize;
    if !entries.is_power_of_two() || entries > 65536 || !(16..=4096).contains(&key_size) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("unsupported RSS table/key sizes {entries}/{key_size}"),
        ));
    }
    let mut data = vec![0u32; HEADER_WORDS + entries + key_size.div_ceil(4)];
    data[..HEADER_WORDS].copy_from_slice(&sizes);
    request.ifr_ifru.ifru_data = data.as_mut_ptr().cast();
    source.ioctl(0x8946, &mut request)?;
    let config = decode::<P>(&data, entries, key_size)?;
    source.check_identity()?;
    Ok(config)
}

fn decode<P: Protocol>(data: &[u32], entries: usize, key_size: usize) -> io::Result<RssConfig<P>> {
    if data[2] as usize != entries || data[3] as usize != key_size {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "RSS sizes changed during query",
        ));
    }
    let flags = data[4].to_ne_bytes();
    if flags[0] != TOEPLITZ || flags[1] != 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "RSS requires Toeplitz without input transformations (function {}, transform {})",
                flags[0], flags[1]
            ),
        ));
    }
    let key: Vec<u8> = data[HEADER_WORDS + entries..]
        .iter()
        .flat_map(|word| word.to_ne_bytes())
        .take(key_size)
        .collect();
    RssConfig::from_verified_parameters(key, data[HEADER_WORDS..HEADER_WORDS + entries].to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Tcp;

    #[test]
    fn unsupported_hash_functions_transformations_and_changed_sizes_are_rejected() {
        let mut data = vec![0u32; HEADER_WORDS + 2 + 4];
        data[2] = 2;
        data[3] = 16;
        data[6] = 7;
        data[7] = 2;
        data[4] = u32::from_ne_bytes([TOEPLITZ, 0, 0, 0]);
        decode::<Tcp>(&data, 2, 16).unwrap();
        for (function, transformation) in [(0, 0), (2, 0), (TOEPLITZ, 1), (TOEPLITZ, 2)] {
            data[4] = u32::from_ne_bytes([function, transformation, 0, 0]);
            assert_eq!(
                decode::<Tcp>(&data, 2, 16).unwrap_err().kind(),
                io::ErrorKind::Unsupported
            );
        }
        data[4] = u32::from_ne_bytes([TOEPLITZ, 0, 0, 0]);
        data[2] = 4;
        assert!(decode::<Tcp>(&data, 2, 16).is_err());
    }
}
