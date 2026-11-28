//! Mapping engine errors onto gRPC status codes and REST responses.

use std::io;

use axe::Error;

/// The errno behind an I/O error, if any.
fn os_error(e: &Error) -> Option<i32> {
    match e {
        Error::Io { source, .. } => source.raw_os_error(),
        _ => None,
    }
}

pub fn status(e: Error) -> tonic::Status {
    use tonic::Status;
    let msg = e.to_string();
    match e {
        Error::InvalidArgument(_) => Status::invalid_argument(msg),
        Error::NotFound(_) => Status::not_found(msg),
        Error::PermissionDenied(_) => Status::permission_denied(msg),
        Error::FailedPrecondition(_) => Status::failed_precondition(msg),
        Error::Conflict(_) => Status::already_exists(msg),
        Error::ResourceExhausted(_) => Status::resource_exhausted(msg),
        Error::Io { ref source, .. } => match source.kind() {
            io::ErrorKind::NotFound => Status::not_found(msg),
            io::ErrorKind::PermissionDenied => Status::permission_denied(msg),
            _ if os_error(&e) == Some(libc::ENOTDIR) => Status::not_found(msg),
            _ => Status::internal(msg),
        },
    }
}

/// HTTP status and API error code for a REST response.
pub fn http(e: &Error) -> (u16, &'static str, String) {
    let msg = e.to_string();
    match e {
        Error::InvalidArgument(_) => (400, "INVALID_ARGUMENT", msg),
        Error::NotFound(_) => (404, "NOT_FOUND", msg),
        Error::PermissionDenied(_) => (403, "PERMISSION_DENIED", msg),
        Error::FailedPrecondition(_) => (412, "FAILED_PRECONDITION", msg),
        Error::Conflict(_) => (409, "CONFLICT", msg),
        Error::ResourceExhausted(_) => (413, "RESOURCE_EXHAUSTED", msg),
        Error::Io { .. } => match os_error(e) {
            Some(libc::ENOENT | libc::ENOTDIR) => (404, "NOT_FOUND", "path does not exist within the sandbox".into()),
            Some(libc::EACCES | libc::EPERM | libc::EROFS) => (403, "PERMISSION_DENIED", "permission denied".into()),
            Some(libc::ENOSPC | libc::EDQUOT) => {
                (507, "RESOURCE_EXHAUSTED", "no space left in the sandbox filesystem".into())
            }
            Some(libc::ENAMETOOLONG) => {
                (400, "INVALID_ARGUMENT", "path or path component is too long for the sandbox filesystem".into())
            }
            Some(libc::ELOOP) => (400, "INVALID_ARGUMENT", "too many levels of symbolic links".into()),
            Some(libc::EEXIST | libc::ENOTEMPTY) => (409, "CONFLICT", msg),
            Some(libc::EISDIR) => (409, "CONFLICT", "path is a directory, not a file".into()),
            _ => (500, "INTERNAL", msg),
        },
    }
}
