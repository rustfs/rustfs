// Copyright 2026 RustFS Team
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

//! S3 Vectors REST JSON boundary and stateless pagination codec.
//! Authentication and storage orchestration remain in the host service.

// Declaration order is the wire operation list and the gateway's Action index.
// Tag operations use the claimed /tags path; all others use POST /<operation>.
macro_rules! vector_operations {
    ($define:ident) => {
        $define! {
            CreateIndex(CreateIndexInput, CreateIndexOutput),
            CreateVectorBucket(CreateVectorBucketInput, CreateVectorBucketOutput),
            DeleteIndex(DeleteIndexInput, DeleteIndexOutput),
            DeleteVectorBucket(DeleteVectorBucketInput, DeleteVectorBucketOutput),
            DeleteVectorBucketPolicy(DeleteVectorBucketPolicyInput, DeleteVectorBucketPolicyOutput),
            DeleteVectors(DeleteVectorsInput, DeleteVectorsOutput),
            GetIndex(GetIndexInput, GetIndexOutput),
            GetVectorBucket(GetVectorBucketInput, GetVectorBucketOutput),
            GetVectorBucketPolicy(GetVectorBucketPolicyInput, GetVectorBucketPolicyOutput),
            GetVectors(GetVectorsInput, GetVectorsOutput),
            ListIndexes(ListIndexesInput, ListIndexesOutput),
            ListTagsForResource(ListTagsForResourceInput, ListTagsForResourceOutput) tags(GET),
            ListVectorBuckets(ListVectorBucketsInput, ListVectorBucketsOutput),
            ListVectors(ListVectorsInput, ListVectorsOutput),
            PutVectorBucketDefaultIndexMode(PutVectorBucketDefaultIndexModeInput, PutVectorBucketDefaultIndexModeOutput),
            PutVectorBucketPolicy(PutVectorBucketPolicyInput, PutVectorBucketPolicyOutput),
            PutVectors(PutVectorsInput, PutVectorsOutput),
            QueryVectors(QueryVectorsInput, QueryVectorsOutput),
            TagResource(TagResourceInput, TagResourceOutput) tags(POST),
            UntagResource(UntagResourceInput, UntagResourceOutput) tags(DELETE),
            UpdateIndexMode(UpdateIndexModeInput, UpdateIndexModeOutput),
            UpdateMetadataConfiguration(UpdateMetadataConfigurationInput, UpdateMetadataConfigurationOutput),
        }
    };
}

pub mod dto;
mod error;
pub mod gateway;
pub mod gateway_error_bridge;
pub mod model_check;
pub mod pagination;
mod route;
mod validation;

pub use error::{ErrorCode, ProtocolError};
pub use route::Route;
pub use validation::{MAX_REQUEST_BODY_BYTES, MAX_TEXT_SEARCH_CONFIGURATIONS};

use dto::*;
use http::{HeaderValue, StatusCode};
use validation::Validate;

macro_rules! define_protocol {
    ($($name:ident($input:ty, $output:ty) $(tags($method:ident))?),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum Operation {
            $($name,)+
        }

        impl Operation {
            pub const ALL: [Self; 22] = [$(Self::$name,)+];

            pub fn name(self) -> &'static str {
                match self {
                    $(Self::$name => stringify!($name),)+
                }
            }
        }

        #[derive(Debug, Clone, PartialEq)]
        pub enum Request {
            $($name($input),)+
        }

        #[derive(Debug, Clone, PartialEq)]
        pub enum Response {
            $($name($output),)+
        }

        impl Request {
            pub fn operation(&self) -> Operation {
                match self {
                    $(Self::$name(_) => Operation::$name,)+
                }
            }

            fn validate(&self, region: &str) -> Result<(), ProtocolError> {
                match self {
                    $(Self::$name(input) => input.validate("", region),)+
                }
            }
        }
    };
}

vector_operations!(define_protocol);

impl Response {
    pub fn body_bytes(&self) -> Result<Vec<u8>, ProtocolError> {
        let result = match self {
            Self::CreateIndex(output) => serde_json::to_vec(output),
            Self::CreateVectorBucket(output) => serde_json::to_vec(output),
            Self::DeleteIndex(_) => Ok(Vec::new()),
            Self::DeleteVectorBucket(_) => Ok(Vec::new()),
            Self::DeleteVectorBucketPolicy(_) => Ok(Vec::new()),
            Self::DeleteVectors(_) => Ok(Vec::new()),
            Self::GetIndex(output) => serde_json::to_vec(output),
            Self::GetVectorBucket(output) => serde_json::to_vec(output),
            Self::GetVectorBucketPolicy(output) => serde_json::to_vec(output),
            Self::GetVectors(output) => serde_json::to_vec(output),
            Self::ListIndexes(output) => serde_json::to_vec(output),
            Self::ListTagsForResource(output) => serde_json::to_vec(output),
            Self::ListVectorBuckets(output) => serde_json::to_vec(output),
            Self::ListVectors(output) => serde_json::to_vec(output),
            Self::PutVectorBucketDefaultIndexMode(_) => Ok(Vec::new()),
            Self::PutVectorBucketPolicy(_) => Ok(Vec::new()),
            Self::PutVectors(_) => Ok(Vec::new()),
            Self::QueryVectors(output) => serde_json::to_vec(output),
            Self::TagResource(_) => Ok(Vec::new()),
            Self::UntagResource(_) => Ok(Vec::new()),
            Self::UpdateIndexMode(_) => Ok(Vec::new()),
            Self::UpdateMetadataConfiguration(output) => serde_json::to_vec(output),
        };
        result.map_err(|_| ProtocolError::new(ErrorCode::InternalServer, "Unable to serialize response"))
    }
    pub fn into_response(self) -> Result<http::Response<Vec<u8>>, ProtocolError> {
        let mut response = http::Response::new(self.body_bytes()?);
        *response.status_mut() = StatusCode::OK;
        response
            .headers_mut()
            .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Ok(response)
    }
}

#[cfg(test)]
mod tests;
