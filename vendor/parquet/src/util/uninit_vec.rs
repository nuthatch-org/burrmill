// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Helpers for growing [`Vec`] without zero-initializing spare capacity.

/// Grows `vec` by `additional` elements without initializing them.
///
/// # Safety
///
/// Callers must fully initialize `vec[old_len..]` before any safe operation
/// can read those elements, and must set `vec.len()` to the number of initialized
/// elements before the vec is used generally.
pub(crate) unsafe fn extend_uninit<T>(vec: &mut Vec<T>, additional: usize) {
    let old_len = vec.len();
    let new_len = old_len
        .checked_add(additional)
        .expect("vec length overflow");
    vec.reserve(additional);
    // SAFETY: capacity was reserved; caller initializes before reads.
    unsafe {
        vec.set_len(new_len);
    }
}