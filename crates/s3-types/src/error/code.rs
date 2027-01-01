// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `S3ErrorCode`: the generated code set with its HTTP statuses, default
//! messages and parsing.
//!
//! Responsible for: including the enum that `build.rs` generates from
//! `src/codes.txt`, the shared table of statuses and default messages,
//! wire-name parsing (`from_bytes`, `FromStr`) and `Display`.
//! Not responsible for: carrying message, status and headers (`S3Error`), or
//! applying a default message to an error (each edge does that when it writes
//! one).
//! Upstream: the `build.rs` output. Downstream: `S3Error`, `compat_s3s`.

use http::StatusCode;
use std::borrow::Cow;
use std::convert::Infallible;
use std::fmt;
use std::str::FromStr;

include!(concat!(env!("OUT_DIR"), "/s3_error_code.rs"));

// Keep each code in a single status group. Both lookups stay exhaustive and
// callers requesting only the status never need to read the message table.
macro_rules! response_defaults {
    ($($status:ident { $($code:ident => $message:literal,)+ })+) => {
        /// The HTTP status a response carrying this code uses; `None` for a
        /// [`S3ErrorCode::Custom`] code, whose status the raiser sets explicitly.
        ///
        /// Sources: the AWS S3 error response list
        /// (<https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html>)
        /// for the REST codes, and the SelectObjectContent error list
        /// (<https://docs.aws.amazon.com/AmazonS3/latest/API/API_SelectObjectContent.html>),
        /// whose codes are all 400. Every row is checked against the pinned s3s
        /// behaviour by `compat_s3s::tests::every_code_matches_the_s3s_status`.
        /// The match is exhaustive on purpose: a code added to `codes.txt` without
        /// a row here does not compile.
        pub fn status_code(&self) -> Option<StatusCode> {
            match self {
                $($(Self::$code)|+ => Some(StatusCode::$status),)+
                Self::Custom(_) => None,
            }
        }

        /// The message legacy RustFS writes for an error of this code raised
        /// without one; `None` for a [`S3ErrorCode::Custom`] code, which has none.
        ///
        /// The text is the pinned s3s per-code default, which s3s attaches when it
        /// builds an error from a bare code; the legacy edge builds every s3s
        /// error that way, so this is what RustFS clients have always received.
        /// Every row is checked against the pinned s3s by
        /// `compat_s3s::tests::every_code_matches_the_s3s_default_message`. The
        /// match is exhaustive on purpose, as in [`Self::status_code`].
        pub fn default_message(&self) -> Option<&'static str> {
            match self {
                $($(Self::$code => Some($message),)+)+
                Self::Custom(_) => None,
            }
        }
    };
}

impl S3ErrorCode {
    response_defaults! {
        NOT_MODIFIED {
            NotModified => "The resource was not changed.",
        }

        UNAUTHORIZED {
            UnauthorizedAccess => "You are not authorized to perform this operation.",
        }

        FORBIDDEN {
            AccessDenied => "Access Denied",
            AllAccessDisabled =>
                "All access to this Amazon S3 resource has been disabled. Contact AWS Support for further assistance.",
            InvalidAccessKeyId => "The AWS access key ID you provided does not exist in our records.",
            InvalidObjectState => "The action is not valid for the current state of the object.",
            // s3s answers 403 here. AWS does not document InvalidRegion.
            InvalidRegion => "You've attempted to create a Multi-Region Access Point in a Region that you haven't opted in to.",
            RequestTimeTooSkewed => "The difference between the request time and the server's time is too large.",
            SignatureDoesNotMatch =>
                "The request signature we calculated does not match the signature you provided. Check your AWS secret access key and signing method. For more information, see REST Authentication and SOAP Authentication for details.",
        }

        NOT_FOUND {
            NoSuchBucket => "The specified bucket does not exist.",
            NoSuchBucketPolicy => "The specified bucket does not have a bucket policy.",
            NoSuchCORSConfiguration => "The specified bucket does not have a CORS configuration.",
            NoSuchKey => "The specified key does not exist.",
            NoSuchLifecycleConfiguration => "The lifecycle configuration does not exist.",
            NoSuchObjectLockConfiguration => "The specified object does not have an ObjectLock configuration.",
            NoSuchResource => "The specified resource doesn't exist.",
            NoSuchTagSet => "The specified tag does not exist.",
            NoSuchUpload =>
                "The specified multipart upload does not exist. The upload ID might be invalid, or the multipart upload might have been aborted or completed.",
            NoSuchVersion => "Indicates that the version ID specified in the request does not match an existing version.",
            NoSuchWebsiteConfiguration => "The specified bucket does not have a website configuration.",
            ObjectLockConfigurationNotFoundError => "The Object Lock configuration does not exist for this bucket.",
            ReplicationConfigurationNotFoundError => "There is no replication configuration for this bucket.",
        }

        METHOD_NOT_ALLOWED {
            MethodNotAllowed => "The specified method is not allowed against this resource.",
        }

        CONFLICT {
            BucketAlreadyExists =>
                "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Please select a different name and try again.",
            BucketAlreadyOwnedByYou =>
                "The bucket you tried to create already exists, and you own it. Amazon S3 returns this error in all AWS Regions except in the North Virginia Region. For legacy compatibility, if you re-create an existing bucket that you already own in the North Virginia Region, Amazon S3 returns 200 OK and resets the bucket access control lists (ACLs).",
            BucketNotEmpty => "The bucket you tried to delete is not empty.",
            ClientTokenConflict => "Your Multi-Region Access Point idempotency token was already used for a different request.",
            InvalidBucketState => "The request is not valid with the current state of the bucket.",
            OperationAborted => "A conflicting conditional action is currently in progress against this resource. Try again.",
            RestoreAlreadyInProgress => "Object restore is already in progress.",
        }

        LENGTH_REQUIRED {
            MissingContentLength => "You must provide the Content-Length HTTP header.",
        }

        PRECONDITION_FAILED {
            PreconditionFailed => "At least one of the preconditions you specified did not hold.",
        }

        RANGE_NOT_SATISFIABLE {
            InvalidRange => "The requested range cannot be satisfied.",
        }

        INTERNAL_SERVER_ERROR {
            InternalError => "We encountered an internal error. Please try again.",
        }

        NOT_IMPLEMENTED {
            NotImplemented => "A header you provided implies functionality that is not implemented.",
        }

        SERVICE_UNAVAILABLE {
            Busy => "The service is unavailable. Try again later.",
            ServiceUnavailable => "Service is unable to handle request.",
            SlowDown => "Reduce your request rate.",
        }

        BAD_REQUEST {
            // Keep the shipped s3s mappings tracked in rustfs/backlog#2684.
            // AWS lists IncorrectEndpoint as 421 and ServerSideEncryptionConfigurationNotFoundError as 404.
            // ResponseInterrupted is undocumented there.
            IncorrectEndpoint => "The specified bucket exists in another Region. Direct requests to the correct endpoint.",
            ResponseInterrupted =>
                "Returned to the original caller when an error is encountered while reading the WriteGetObjectResponse body.",
            ServerSideEncryptionConfigurationNotFoundError => "The server-side encryption configuration was not found.",
            // REST request errors.
            AuthorizationHeaderMalformed => "The authorization header you provided is invalid.",
            BadDigest => "The Content-MD5 you specified did not match what we received.",
            EntityTooLarge => "Your proposed upload exceeds the maximum allowed object size.",
            EntityTooSmall => "Your proposed upload is smaller than the minimum allowed size",
            ExpiredToken => "The provided token has expired.",
            IncompleteBody => "You did not provide the number of bytes specified by the Content-Length HTTP header",
            InvalidArgument => "Invalid argument.",
            InvalidBucketName => "The specified bucket is not valid.",
            InvalidDigest => "The Content-MD5 you specified is not valid.",
            InvalidLocationConstraint =>
                "The specified location constraint is not valid. For more information about Regions, see How to Select a Region for Your Buckets.",
            InvalidPart =>
                "One or more of the specified parts could not be found. The part might not have been uploaded, or the specified entity tag might not have matched the part's entity tag.",
            InvalidPartOrder =>
                "The list of parts was not in ascending order. Parts list must be specified in order by part number.",
            InvalidPolicyDocument => "The content of the form does not meet the conditions specified in the policy document.",
            InvalidRequest => "Invalid request.",
            InvalidRequestParameter =>
                "The value of a parameter in the SelectRequest element is not valid. Check the service API documentation and try again.",
            InvalidStorageClass => "The storage class you specified is not valid.",
            InvalidTag =>
                "Your request contains tag input that is not valid. For example, your request might contain duplicate keys, keys or values that are too long, or system tags.",
            KeyTooLongError => "Your key is too long.",
            MalformedPOSTRequest => "The body of your POST request is not well-formed multipart/form-data.",
            MalformedPolicy => "Your policy contains a principal that is not valid.",
            MalformedXML =>
                "This happens when the user sends malformed XML (XML that doesn't conform to the published XSD) for the configuration. The error message is, \"The XML you provided was not well-formed or did not validate against our published schema.\"",
            MetadataTooLarge => "Your metadata headers exceed the maximum allowed metadata size.",
            MissingRequestBodyError =>
                "This happens when the user sends an empty XML document as a request. The error message is, \"Request body is empty.\"",
            MissingRequiredParameter =>
                "The SelectRequest entity is missing a required parameter. Check the service documentation and try again.",
            MissingSecurityHeader => "Your request is missing a required header.",
            RequestTimeout => "Your socket connection to the server was not read from or written to within the timeout period.",
            UnexpectedContent => "This request does not support content.",
            UnsupportedRangeHeader => "A range header is not supported for this operation.",
        }

        BAD_REQUEST {
            // SelectObjectContent errors.
            AmbiguousFieldName =>
                "The field name matches to multiple fields in the file. Check the SQL expression and the file, and try again.",
            CSVParsingError => "An error occurred while parsing the CSV file. Check the file and try again.",
            CastFailed => "An attempt to convert from one data type to another using CAST failed in the SQL expression.",
            EmptyRequestBody => "The request body cannot be empty.",
            EvaluatorBindingDoesNotExist => "A column name or a path provided does not exist in the SQL expression.",
            EvaluatorInvalidArguments => "There is an incorrect number of arguments in the function call in the SQL expression.",
            EvaluatorInvalidTimestampFormatPattern => "The timestamp format string in the SQL expression is not valid.",
            EvaluatorInvalidTimestampFormatPatternSymbol =>
                "The timestamp format pattern contains a symbol in the SQL expression that is not valid.",
            EvaluatorInvalidTimestampFormatPatternSymbolForParsing =>
                "The timestamp format pattern contains a valid format symbol that cannot be applied to timestamp parsing in the SQL expression.",
            EvaluatorInvalidTimestampFormatPatternToken =>
                "The timestamp format pattern contains a token in the SQL expression that is not valid.",
            EvaluatorTimestampFormatPatternDuplicateFields =>
                "The timestamp format pattern contains multiple format specifiers representing the timestamp field in the SQL expression.",
            EvaluatorTimestampFormatPatternHourClockAmPmMismatch =>
                "The timestamp format pattern contains a 12-hour hour of day format symbol but doesn't also contain an AM/PM field, or it contains a 24-hour hour of day format specifier and contains an AM/PM field in the SQL expression.",
            EvaluatorUnterminatedTimestampFormatPatternToken =>
                "The timestamp format pattern contains an unterminated token in the SQL expression.",
            ExpressionTooLong => "The SQL expression is too long. The maximum byte-length for an SQL expression is 256 KB.",
            IllegalSqlFunctionArgument => "An illegal argument was used in the SQL function.",
            IncorrectSqlFunctionArgumentType =>
                "An incorrect argument type was specified in a function call in the SQL expression.",
            IntegerOverflow => "An integer overflow or underflow occurred in the SQL expression.",
            InvalidCast => "An attempt to convert from one data type to another using CAST failed in the SQL expression.",
            InvalidColumnIndex => "The column index in the SQL expression is not valid.",
            InvalidCompressionFormat => "The file is not in a supported compression format. Only GZIP and BZIP2 are supported.",
            InvalidDataSource => "The data source type is not valid. Only CSV, JSON, and Parquet are supported.",
            InvalidDataType => "The SQL expression contains a data type that is not valid.",
            InvalidExpressionType => "The ExpressionType value is not valid. Only SQL expressions are supported.",
            InvalidFileHeaderInfo => "The FileHeaderInfo value is not valid. Only NONE, USE, and IGNORE are supported.",
            InvalidJsonType => "The JsonType value is not valid. Only DOCUMENT and LINES are supported.",
            InvalidKeyPath => "The key path in the SQL expression is not valid.",
            InvalidQuoteFields => "The QuoteFields value is not valid. Only ALWAYS and ASNEEDED are supported.",
            InvalidTableAlias => "The SQL expression contains a table alias that is not valid.",
            InvalidTextEncoding => "The encoding type is not valid. Only UTF-8 encoding is supported.",
            JSONParsingError => "An error occurred while parsing the JSON file. Check the file and try again.",
            LexerInvalidChar => "The SQL expression contains a character that is not valid.",
            LexerInvalidIONLiteral => "The SQL expression contains an operator that is not valid.",
            LexerInvalidLiteral => "The SQL expression contains an operator that is not valid.",
            LexerInvalidOperator => "The SQL expression contains a literal that is not valid.",
            LikeInvalidInputs => "The argument given to the LIKE clause in the SQL expression is not valid.",
            ObjectSerializationConflict =>
                "InputSerialization specifies more than one format (CSV, JSON, or Parquet), or OutputSerialization specifies more than one format (CSV or JSON). For InputSerialization and OutputSerialization, you can specify only one format for each.",
            OverMaxRecordSize =>
                "The length of a record in the input or result is greater than the maxCharsPerRecord limit of 1 MB.",
            ParquetParsingError => "An error occurred while parsing the Parquet file. Check the file and try again.",
            ParseAsteriskIsNotAloneInSelectList =>
                "Other expressions are not allowed in the SELECT list when * is used without dot notation in the SQL expression.",
            ParseCannotMixSqbAndWildcardInSelectList =>
                "Cannot mix [] and * in the same expression in a SELECT list in the SQL expression.",
            ParseCastArity => "The SQL expression CAST has incorrect arity.",
            ParseEmptySelect => "The SQL expression contains an empty SELECT clause.",
            ParseExpected2TokenTypes => "The expected token in the SQL expression was not found.",
            ParseExpectedArgumentDelimiter => "The expected argument delimiter in the SQL expression was not found.",
            ParseExpectedDatePart => "The expected date part in the SQL expression was not found.",
            ParseExpectedExpression => "The expected SQL expression was not found.",
            ParseExpectedIdentForAlias => "The expected identifier for the alias in the SQL expression was not found.",
            ParseExpectedIdentForAt => "The expected identifier for AT name in the SQL expression was not found.",
            ParseExpectedIdentForGroupName => "GROUP is not supported in the SQL expression.",
            ParseExpectedKeyword => "The expected keyword in the SQL expression was not found.",
            ParseExpectedLeftParenAfterCast => "The expected left parenthesis after CAST in the SQL expression was not found.",
            ParseExpectedLeftParenBuiltinFunctionCall => "The expected left parenthesis in the SQL expression was not found.",
            ParseExpectedLeftParenValueConstructor => "The expected left parenthesis in the SQL expression was not found.",
            ParseExpectedMember => "The SQL expression contains an unsupported use of MEMBER.",
            ParseExpectedNumber => "The expected number in the SQL expression was not found.",
            ParseExpectedRightParenBuiltinFunctionCall =>
                "The expected right parenthesis character in the SQL expression was not found.",
            ParseExpectedTokenType => "The expected token in the SQL expression was not found.",
            ParseExpectedTypeName => "The expected type name in the SQL expression was not found.",
            ParseExpectedWhenClause => "The expected WHEN clause in the SQL expression was not found. CASE is not supported.",
            ParseInvalidContextForWildcardInSelectList => "The use of * in the SELECT list in the SQL expression is not valid.",
            ParseInvalidTypeParam => "The SQL expression contains a parameter value that is not valid.",
            ParseMalformedJoin => "JOIN is not supported in the SQL expression.",
            ParseMissingIdentAfterAt => "The expected identifier after the @ symbol in the SQL expression was not found.",
            ParseNonUnaryAgregateFunctionCall => "Only one argument is supported for aggregate functions in the SQL expression.",
            ParseSelectMissingFrom => "The SQL expression contains a missing FROM after the SELECT list.",
            ParseUnexpectedOperator => "The SQL expression contains an unexpected operator.",
            ParseUnexpectedTerm => "The SQL expression contains an unexpected term.",
            ParseUnexpectedToken => "The SQL expression contains an unexpected token.",
            ParseUnknownOperator => "The SQL expression contains an operator that is not valid.",
            ParseUnsupportedAlias => "The SQL expression contains an unsupported use of ALIAS.",
            ParseUnsupportedCallWithStar => "Only COUNT with (*) as a parameter is supported in the SQL expression.",
            ParseUnsupportedCase => "The SQL expression contains an unsupported use of CASE.",
            ParseUnsupportedCaseClause => "The SQL expression contains an unsupported use of CASE.",
            ParseUnsupportedLiteralsGroupBy => "The SQL expression contains an unsupported use of GROUP BY.",
            ParseUnsupportedSelect => "The SQL expression contains an unsupported use of SELECT.",
            ParseUnsupportedSyntax => "The SQL expression contains unsupported syntax.",
            ParseUnsupportedToken => "The SQL expression contains an unsupported token.",
            TruncatedInput =>
                "Object decompression failed. Check that the object is properly compressed using the format specified in the request.",
            UnsupportedFunction => "We encountered an unsupported SQL function.",
            UnsupportedScanRangeInput => "Scan range queries are not supported on this type of object.",
            UnsupportedSqlOperation => "We encountered an unsupported SQL operation.",
            UnsupportedSqlStructure => "We encountered an unsupported SQL structure. Check the SQL Reference.",
            UnsupportedSyntax => "We encountered syntax that is not valid.",
            ValueParseFailure => "A timestamp parse failure occurred in the SQL expression.",
        }
    }

    /// Parses a wire code: the exact name first, then the name ignoring ASCII
    /// case, and otherwise [`S3ErrorCode::Custom`] carrying the input verbatim.
    /// Only bytes that are not UTF-8 are refused.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(bytes).ok()?;
        Some(Self::parse(text))
    }

    fn parse(text: &str) -> Self {
        Self::named_from_exact(text)
            .or_else(|| Self::named_from_lowercase(&text.to_ascii_lowercase()))
            .unwrap_or_else(|| Self::Custom(Cow::Owned(text.to_owned())))
    }
}

impl FromStr for S3ErrorCode {
    type Err = Infallible;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Ok(Self::parse(text))
    }
}

impl fmt::Display for S3ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
