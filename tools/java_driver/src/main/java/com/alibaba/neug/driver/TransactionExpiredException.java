/**
 * Copyright 2020 Alibaba Group Holding Limited.
 *
 * <p>Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 * <p>http://www.apache.org/licenses/LICENSE-2.0
 *
 * <p>Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alibaba.neug.driver;

/**
 * An explicit transaction operation received HTTP 410 (ERR_TX_TIMEOUT or ERR_TX_NOT_FOUND).
 *
 * <p>The transaction has expired or no longer exists. It is closed locally and its session may be
 * reused. The protocol maps both server errors to HTTP 410, so this exception does not distinguish
 * expiration from an already-ended or unknown transaction. The message retains the server body.
 */
public class TransactionExpiredException extends RuntimeException {
    public TransactionExpiredException(String message) {
        super(message);
    }
}
