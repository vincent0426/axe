//! Mapping engine errors onto gRPC status codes and REST responses.

use axe::Error;
use tonic::Code;

/// How one error is reported on each surface. `message` replaces the
/// error's own text on REST, as sandboxd words it.
struct Class {
    code: Code,
    http: u16,
    name: &'static str,
    message: Option<&'static str>,
}

const fn class(code: Code, http: u16, name: &'static str, message: Option<&'static str>) -> Class {
    Class { code, http, name, message }
}

fn classify(e: &Error) -> Class {
    match e {
        Error::InvalidArgument(_) => class(Code::InvalidArgument, 400, "INVALID_ARGUMENT", None),
        Error::NotFound(_) => class(Code::NotFound, 404, "NOT_FOUND", None),
        Error::PermissionDenied(_) => class(Code::PermissionDenied, 403, "PERMISSION_DENIED", None),
        Error::FailedPrecondition(_) => class(Code::FailedPrecondition, 412, "FAILED_PRECONDITION", None),
        Error::Conflict(_) => class(Code::AlreadyExists, 409, "CONFLICT", None),
        Error::ResourceExhausted(_) => class(Code::ResourceExhausted, 413, "RESOURCE_EXHAUSTED", None),
        Error::Io { source, .. } => match source.raw_os_error() {
            Some(libc::ENOENT | libc::ENOTDIR) => {
                class(Code::NotFound, 404, "NOT_FOUND", Some("path does not exist within the sandbox"))
            }
            Some(libc::EACCES | libc::EPERM | libc::EROFS) => {
                class(Code::PermissionDenied, 403, "PERMISSION_DENIED", Some("permission denied"))
            }
            Some(libc::ENOSPC | libc::EDQUOT) => class(
                Code::ResourceExhausted,
                507,
                "RESOURCE_EXHAUSTED",
                Some("no space left in the sandbox filesystem"),
            ),
            Some(libc::ENAMETOOLONG) => class(
                Code::InvalidArgument,
                400,
                "INVALID_ARGUMENT",
                Some("path or path component is too long for the sandbox filesystem"),
            ),
            Some(libc::ELOOP) => {
                class(Code::InvalidArgument, 400, "INVALID_ARGUMENT", Some("too many levels of symbolic links"))
            }
            Some(libc::EEXIST) => class(Code::AlreadyExists, 409, "CONFLICT", None),
            Some(libc::ENOTEMPTY) => class(Code::FailedPrecondition, 409, "CONFLICT", None),
            Some(libc::EISDIR) => {
                class(Code::FailedPrecondition, 409, "CONFLICT", Some("path is a directory, not a file"))
            }
            _ => class(Code::Internal, 500, "INTERNAL", None),
        },
        _ => class(Code::Internal, 500, "INTERNAL", None),
    }
}

/// Whether resolving a directory failed because the path is not one: the
/// engine reports that as `InvalidArgument` when it sees the file type, or
/// as `Conflict` when the open finds a file swapped in.
pub fn is_not_a_directory(e: &Error) -> bool {
    match e {
        Error::InvalidArgument(m) => m.starts_with("not a directory"),
        Error::Conflict(m) => m.ends_with("not a directory"),
        _ => false,
    }
}

pub fn status(e: Error) -> tonic::Status {
    tonic::Status::new(classify(&e).code, e.to_string())
}

/// HTTP status and API error code for a REST response.
pub fn http(e: &Error) -> (u16, &'static str, String) {
    let c = classify(e);
    (c.http, c.name, c.message.map_or_else(|| e.to_string(), Into::into))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_map_to_matching_grpc_and_rest_codes() {
        let io = |errno| Error::io("op", std::io::Error::from_raw_os_error(errno));
        let cases = [
            (Error::InvalidArgument("x".into()), Code::InvalidArgument, 400),
            (Error::NotFound("x".into()), Code::NotFound, 404),
            (Error::PermissionDenied("x".into()), Code::PermissionDenied, 403),
            (Error::FailedPrecondition("x".into()), Code::FailedPrecondition, 412),
            (Error::Conflict("x".into()), Code::AlreadyExists, 409),
            (Error::ResourceExhausted("x".into()), Code::ResourceExhausted, 413),
            (io(libc::ENOENT), Code::NotFound, 404),
            (io(libc::ENOTDIR), Code::NotFound, 404),
            (io(libc::EACCES), Code::PermissionDenied, 403),
            (io(libc::EPERM), Code::PermissionDenied, 403),
            (io(libc::EROFS), Code::PermissionDenied, 403),
            (io(libc::ENOSPC), Code::ResourceExhausted, 507),
            (io(libc::EDQUOT), Code::ResourceExhausted, 507),
            (io(libc::ENAMETOOLONG), Code::InvalidArgument, 400),
            (io(libc::ELOOP), Code::InvalidArgument, 400),
            (io(libc::EEXIST), Code::AlreadyExists, 409),
            (io(libc::ENOTEMPTY), Code::FailedPrecondition, 409),
            (io(libc::EISDIR), Code::FailedPrecondition, 409),
            (io(libc::EIO), Code::Internal, 500),
            (Error::io("op", std::io::Error::other("x")), Code::Internal, 500),
        ];
        for (e, code, http_status) in cases {
            let what = format!("{e:?}");
            assert_eq!(http(&e).0, http_status, "{what}");
            assert_eq!(status(e).code(), code, "{what}");
        }
    }
}
