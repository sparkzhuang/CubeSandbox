// Copyright (c) 2024 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0

const CUBE_GPU_RPC_MAGIC: u32 = 0x43554441;

#[repr(C, packed)]
#[derive(Clone, Debug)]
pub struct RpcHeader {
    pub magic: u32,
    pub version: u32,
    pub api_id: u32,
    pub flags: u32,
    pub request_id: u64,
    pub session_id: u64,
    pub payload_len: u32,
    pub status: u32,
}
