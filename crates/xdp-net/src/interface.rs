use std::{
    ffi::CString,
    fs::File,
    io,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::fs::MetadataExt,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InterfaceIdentity {
    pub(crate) namespace_device: u64,
    pub(crate) namespace_inode: u64,
    pub(crate) index: u32,
}

/// A socket retains its creation namespace even when the calling thread uses setns.
#[derive(Debug)]
pub(crate) struct InterfaceQuery {
    fd: OwnedFd,
    name: CString,
    pub(crate) identity: InterfaceIdentity,
}

impl InterfaceQuery {
    pub(crate) fn open(interface: &str) -> io::Result<Self> {
        let name = CString::new(interface).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "interface name contains NUL")
        })?;
        if name.as_bytes_with_nul().len() > libc::IFNAMSIZ {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "interface name is too long",
            ));
        }
        let namespace = File::open("/proc/thread-self/ns/net")?.metadata()?;
        // SAFETY: creates a fresh descriptor, exclusively owned below.
        let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: socket succeeded and ownership has not been transferred.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let mut query = Self {
            fd,
            name,
            identity: InterfaceIdentity {
                namespace_device: namespace.dev(),
                namespace_inode: namespace.ino(),
                index: 0,
            },
        };
        query.identity.index = query.index()?;
        Ok(query)
    }

    pub(crate) fn request(&self) -> libc::ifreq {
        // SAFETY: ifreq permits zero initialization before setting its name/data.
        let mut request: libc::ifreq = unsafe { std::mem::zeroed() };
        for (destination, source) in request
            .ifr_name
            .iter_mut()
            .zip(self.name.as_bytes_with_nul())
        {
            *destination = *source as libc::c_char;
        }
        request
    }

    pub(crate) fn ioctl(
        &self,
        command: libc::c_ulong,
        request: &mut libc::ifreq,
    ) -> io::Result<()> {
        // SAFETY: internal callers supply initialized, writable storage matching
        // the command's ABI, including any advertised flexible-array capacity.
        let result =
            unsafe { libc::ioctl(self.fd.as_raw_fd(), command, std::ptr::from_mut(request)) };
        if result != 0 {
            let error = io::Error::last_os_error();
            return Err(io::Error::new(
                error.kind(),
                format!("{}: interface query: {error}", self.name.to_string_lossy()),
            ));
        }
        Ok(())
    }

    fn index(&self) -> io::Result<u32> {
        let mut request = self.request();
        self.ioctl(libc::SIOCGIFINDEX, &mut request)?;
        // SAFETY: SIOCGIFINDEX initialized the index member of the union.
        let index = unsafe { request.ifr_ifru.ifru_ifindex };
        u32::try_from(index).map_err(|_| io::Error::other("invalid interface index"))
    }

    pub(crate) fn check_identity(&self) -> io::Result<()> {
        if self.index()? != self.identity.index {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "interface was replaced in the RSS query namespace",
            ));
        }
        Ok(())
    }
}
