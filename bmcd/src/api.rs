// Copyright 2023 Turing Machines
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
pub mod access;
pub mod acme;
pub mod address;
pub mod audit;
pub mod audit_value;
pub mod into_legacy_response;
pub mod legacy;
pub mod metrics;
pub mod network;
pub mod openapi;
pub mod otlp;
pub mod paths;
pub mod responses;
pub mod ssh_keys;
pub mod storage;
pub mod syslog;
pub mod tls;
pub mod x509_name;
use self::into_legacy_response::{LegacyResponse, LegacyResult};
use crate::hal::NodeId;
use actix_web::web;
use std::str::FromStr;

pub fn get_node_param(
    query: &web::Query<std::collections::HashMap<String, String>>,
) -> LegacyResult<NodeId> {
    let Some(node_str) = query.get("node") else {
        return Err(LegacyResponse::bad_request("Missing `node` parameter"));
    };

    let Ok(node_num) = i32::from_str(node_str) else {
        return Err(LegacyResponse::bad_request(
            "Parameter `node` is not a number",
        ));
    };

    let Ok(node) = node_num.try_into() else {
        return Err(LegacyResponse::bad_request(
            "Parameter `node` is out of range 0..3 of node IDs",
        ));
    };

    Ok(node)
}

#[cfg(test)]
mod tests {
    use super::get_node_param;
    use crate::hal::NodeId;
    use actix_web::web;
    use std::collections::HashMap;

    fn query(node: &str) -> web::Query<HashMap<String, String>> {
        web::Query(HashMap::from([("node".to_string(), node.to_string())]))
    }

    #[test]
    fn get_node_param_accepts_zero_through_three() {
        assert_eq!(get_node_param(&query("0")).unwrap(), NodeId::Node1);
        assert_eq!(get_node_param(&query("1")).unwrap(), NodeId::Node2);
        assert_eq!(get_node_param(&query("2")).unwrap(), NodeId::Node3);
        assert_eq!(get_node_param(&query("3")).unwrap(), NodeId::Node4);
    }

    #[test]
    fn get_node_param_refuses_values_that_used_to_wrap() {
        for bad in ["4", "256", "257", "-256", "-1"] {
            let err = get_node_param(&query(bad)).expect_err(bad);
            let crate::api::into_legacy_response::LegacyResponse::Error(status, message) = err
            else {
                panic!("{bad}: expected a 400, got {err:?}");
            };
            assert_eq!(status, actix_web::http::StatusCode::BAD_REQUEST, "{bad}");
            assert!(message.contains("out of range 0..3"), "{bad}: {message}");
        }
    }
}
