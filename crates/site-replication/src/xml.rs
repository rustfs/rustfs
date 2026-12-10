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

//! Gateway-codec XML helpers for bucket configurations handled by site replication.

use rustfs_gateway_types::persistence::{
    PersistedLifecycleConfiguration, PersistedReplicationConfiguration, PersistedVersioningConfiguration, PersistenceCodecError,
    parse_lifecycle_legacy_dates, parse_replication, parse_versioning, serialize_lifecycle_legacy_dates, serialize_replication,
    serialize_versioning,
};

pub trait BucketConfigXml: Sized {
    fn decode_config_xml(input: &[u8]) -> Result<Self, PersistenceCodecError>;
    fn encode_config_xml(&self) -> Result<Vec<u8>, PersistenceCodecError>;
}

pub fn deserialize<T: BucketConfigXml>(input: &[u8]) -> Result<T, PersistenceCodecError> {
    T::decode_config_xml(input)
}

pub fn serialize<T: BucketConfigXml>(val: &T) -> Result<Vec<u8>, PersistenceCodecError> {
    val.encode_config_xml()
}

impl BucketConfigXml for PersistedReplicationConfiguration {
    fn decode_config_xml(input: &[u8]) -> Result<Self, PersistenceCodecError> {
        parse_replication(input)
    }

    fn encode_config_xml(&self) -> Result<Vec<u8>, PersistenceCodecError> {
        serialize_replication(self)
    }
}

impl BucketConfigXml for PersistedLifecycleConfiguration {
    fn decode_config_xml(input: &[u8]) -> Result<Self, PersistenceCodecError> {
        parse_lifecycle_legacy_dates(input)
    }

    fn encode_config_xml(&self) -> Result<Vec<u8>, PersistenceCodecError> {
        serialize_lifecycle_legacy_dates(self)
    }
}

impl BucketConfigXml for PersistedVersioningConfiguration {
    fn decode_config_xml(input: &[u8]) -> Result<Self, PersistenceCodecError> {
        parse_versioning(input)
    }

    fn encode_config_xml(&self) -> Result<Vec<u8>, PersistenceCodecError> {
        Ok(serialize_versioning(self))
    }
}
