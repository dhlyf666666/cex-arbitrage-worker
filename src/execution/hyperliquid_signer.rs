use anyhow::{Context, Result};
use k256::ecdsa::SigningKey;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha3::{Digest, Keccak256};

const HL_EIP712_DOMAIN_NAME: &str = "Exchange";
const HL_EIP712_DOMAIN_VERSION: &str = "1";
const HL_EIP712_CHAIN_ID: u64 = 1337;
const HL_MAINNET_AGENT_SOURCE: &str = "a";
const HL_TESTNET_AGENT_SOURCE: &str = "b";
const EIP712_DOMAIN_TYPE: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";
const EIP712_AGENT_TYPE: &str = "Agent(string source,bytes32 connectionId)";
const ETHEREUM_ADDRESS_BYTES: usize = 20;
const PRIVATE_KEY_BYTES: usize = 32;

/// Hyperliquid L1 订单在 `/exchange` 接口与 MsgPack 哈希中的标准精简字段模型。
#[derive(Debug, Clone)]
pub struct HyperliquidOrderWire {
    pub asset_id: u32,
    pub is_buy: bool,
    pub limit_px: String,
    pub sz: String,
    pub reduce_only: bool,
    pub tif: &'static str,
    pub cloid_hex: Option<String>,
}

/// Hyperliquid EIP-712 ECDSA 签名三元组 `(r, s, v)`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HyperliquidSignature {
    pub r: String,
    pub s: String,
    pub v: u8,
}

/// Hyperliquid `/exchange` 完整已签名 POST 请求体。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HyperliquidSignedPayload {
    pub action: Value,
    pub nonce: u64,
    pub signature: HyperliquidSignature,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vault_address: Option<String>,
}

/// 负责 Hyperliquid L1 订单、撤单与 HLP 金库划转的确定性 MsgPack 编码、Keccak-256 `connectionId` 计算及 EIP-712 `Phantom Agent` 离线签名。
pub struct HyperliquidEip712Signer {
    signing_key: SigningKey,
    wallet_address: String,
}

impl HyperliquidEip712Signer {
    /// 从 `0x` 前缀或裸 64 位十六进制以太坊私钥（支持 API Agent 子钱包私钥或主钱包私钥）构造签名器。
    pub fn from_private_key_hex(raw_hex: &str) -> Result<Self> {
        let trimmed = raw_hex.trim();
        let clean = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
            .unwrap_or(trimmed);
        let key_bytes =
            hex::decode(clean).context("Hyperliquid private key must be valid hex string")?;
        if key_bytes.len() != PRIVATE_KEY_BYTES {
            anyhow::bail!(
                "Hyperliquid private key must be 32 bytes (64 hex chars), got {} bytes",
                key_bytes.len()
            );
        }
        let signing_key = SigningKey::from_slice(&key_bytes)
            .context("invalid secp256k1 private key scalar for Hyperliquid")?;
        let wallet_address = derive_ethereum_address_hex(&signing_key);
        Ok(Self {
            signing_key,
            wallet_address,
        })
    }

    /// 返回当前私钥派生的标准小写 `0x` 20 字节以太坊地址。
    pub fn address_hex(&self) -> &str {
        &self.wallet_address
    }

    /// 对单笔 L1 限价/IOC/Alo(Post-Only) 委托执行 MsgPack + Phantom Agent EIP-712 签名并返回完整 `/exchange` 请求体。
    pub fn sign_order_action(
        &self,
        wire: &HyperliquidOrderWire,
        nonce_ms: u64,
        vault_address: Option<&str>,
        is_mainnet: bool,
    ) -> Result<HyperliquidSignedPayload> {
        let norm_vault = normalize_optional_eth_address(vault_address)?;
        let msgpack_bytes = encode_order_action_msgpack(std::slice::from_ref(wire));
        let connection_id =
            compute_l1_connection_id(&msgpack_bytes, nonce_ms, norm_vault.as_deref())?;
        let signature = self.sign_phantom_agent(&connection_id, is_mainnet)?;
        let action = build_order_action_json(wire);
        Ok(HyperliquidSignedPayload {
            action,
            nonce: nonce_ms,
            signature,
            vault_address: norm_vault,
        })
    }

    /// 对单笔按 `oid` 撤单的 L1 动作执行 MsgPack + Phantom Agent EIP-712 签名。
    pub fn sign_cancel_action(
        &self,
        asset_id: u32,
        oid: u64,
        nonce_ms: u64,
        vault_address: Option<&str>,
        is_mainnet: bool,
    ) -> Result<HyperliquidSignedPayload> {
        let norm_vault = normalize_optional_eth_address(vault_address)?;
        let msgpack_bytes = encode_cancel_action_msgpack(asset_id, oid);
        let connection_id =
            compute_l1_connection_id(&msgpack_bytes, nonce_ms, norm_vault.as_deref())?;
        let signature = self.sign_phantom_agent(&connection_id, is_mainnet)?;
        let action = json!({
            "type": "cancel",
            "cancels": [{ "a": asset_id, "o": oid }]
        });
        Ok(HyperliquidSignedPayload {
            action,
            nonce: nonce_ms,
            signature,
            vault_address: norm_vault,
        })
    }

    fn sign_phantom_agent(
        &self,
        connection_id: &[u8; 32],
        is_mainnet: bool,
    ) -> Result<HyperliquidSignature> {
        let source = if is_mainnet {
            HL_MAINNET_AGENT_SOURCE
        } else {
            HL_TESTNET_AGENT_SOURCE
        };
        let digest = compute_phantom_agent_eip712_digest(source, connection_id);
        let (sig, recid) = self
            .signing_key
            .sign_prehash_recoverable(&digest)
            .context("secp256k1 recoverable prehash signature failed")?;
        let raw = sig.to_bytes();
        Ok(HyperliquidSignature {
            r: format!("0x{}", hex::encode(&raw[..32])),
            s: format!("0x{}", hex::encode(&raw[32..64])),
            v: 27 + recid.to_byte(),
        })
    }
}

/// 按 Hyperliquid `float_to_wire` 规范格式化价格与数量十进制字符串（剥离末尾多余 `0` 与小数点，防止哈希不一致）。
pub fn format_hl_wire_decimal(val: Decimal) -> String {
    let normalized = val.normalize();
    if normalized.is_zero() {
        return "0".to_string();
    }
    normalized.to_string()
}

/// 校验并规范化 20 字节以太坊地址为全小写 `0x...` 字符串。
pub fn normalize_eth_address(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    let clean = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    let bytes = hex::decode(clean).context("Ethereum address must be valid hex")?;
    if bytes.len() != ETHEREUM_ADDRESS_BYTES {
        anyhow::bail!(
            "Ethereum address must be 20 bytes (40 hex chars), got {} bytes",
            bytes.len()
        );
    }
    Ok(format!("0x{}", hex::encode(bytes)))
}

fn normalize_optional_eth_address(opt: Option<&str>) -> Result<Option<String>> {
    match opt.map(str::trim).filter(|s| !s.is_empty()) {
        Some(addr) => Ok(Some(normalize_eth_address(addr)?)),
        None => Ok(None),
    }
}

fn derive_ethereum_address_hex(signing_key: &SigningKey) -> String {
    let uncompressed = signing_key.verifying_key().to_encoded_point(false);
    let pub_bytes = &uncompressed.as_bytes()[1..];
    let hash = keccak256(pub_bytes);
    format!("0x{}", hex::encode(&hash[12..32]))
}

fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(data);
    hasher.finalize().into()
}

/// 计算 Hyperliquid L1 `connectionId = Keccak256(msgpack(action) || u64_be(nonce) || vault_marker)`。
pub fn compute_l1_connection_id(
    msgpack_action: &[u8],
    nonce_ms: u64,
    vault_address: Option<&str>,
) -> Result<[u8; 32]> {
    let mut buf = Vec::with_capacity(msgpack_action.len() + 32);
    buf.extend_from_slice(msgpack_action);
    buf.extend_from_slice(&nonce_ms.to_be_bytes());
    match vault_address {
        None => buf.push(0x00),
        Some(addr) => {
            let clean = addr
                .trim()
                .strip_prefix("0x")
                .or_else(|| addr.trim().strip_prefix("0X"))
                .unwrap_or(addr.trim());
            let addr_bytes = hex::decode(clean).context("invalid vault address hex")?;
            if addr_bytes.len() != ETHEREUM_ADDRESS_BYTES {
                anyhow::bail!("vault address must be 20 bytes");
            }
            buf.push(0x01);
            buf.extend_from_slice(&addr_bytes);
        }
    }
    Ok(keccak256(&buf))
}

/// 计算 EIP-712 `Exchange` 域（`chainId = 1337`）下的 `Agent(string source, bytes32 connectionId)` 32 字节摘要。
pub fn compute_phantom_agent_eip712_digest(source: &str, connection_id: &[u8; 32]) -> [u8; 32] {
    let domain_type_hash = keccak256(EIP712_DOMAIN_TYPE.as_bytes());
    let name_hash = keccak256(HL_EIP712_DOMAIN_NAME.as_bytes());
    let ver_hash = keccak256(HL_EIP712_DOMAIN_VERSION.as_bytes());
    let mut chain_id_word = [0u8; 32];
    chain_id_word[24..32].copy_from_slice(&HL_EIP712_CHAIN_ID.to_be_bytes());
    let zero_contract_word = [0u8; 32];

    let mut domain_buf = Vec::with_capacity(160);
    domain_buf.extend_from_slice(&domain_type_hash);
    domain_buf.extend_from_slice(&name_hash);
    domain_buf.extend_from_slice(&ver_hash);
    domain_buf.extend_from_slice(&chain_id_word);
    domain_buf.extend_from_slice(&zero_contract_word);
    let domain_separator = keccak256(&domain_buf);

    let agent_type_hash = keccak256(EIP712_AGENT_TYPE.as_bytes());
    let source_hash = keccak256(source.as_bytes());
    let mut struct_buf = Vec::with_capacity(96);
    struct_buf.extend_from_slice(&agent_type_hash);
    struct_buf.extend_from_slice(&source_hash);
    struct_buf.extend_from_slice(connection_id);
    let struct_hash = keccak256(&struct_buf);

    let mut final_buf = [0u8; 66];
    final_buf[0] = 0x19;
    final_buf[1] = 0x01;
    final_buf[2..34].copy_from_slice(&domain_separator);
    final_buf[34..66].copy_from_slice(&struct_hash);
    keccak256(&final_buf)
}

fn build_order_action_json(wire: &HyperliquidOrderWire) -> Value {
    let mut order_obj = serde_json::Map::with_capacity(7);
    order_obj.insert("a".to_string(), json!(wire.asset_id));
    order_obj.insert("b".to_string(), json!(wire.is_buy));
    order_obj.insert("p".to_string(), json!(wire.limit_px));
    order_obj.insert("s".to_string(), json!(wire.sz));
    order_obj.insert("r".to_string(), json!(wire.reduce_only));
    order_obj.insert("t".to_string(), json!({ "limit": { "tif": wire.tif } }));
    if let Some(ref cloid) = wire.cloid_hex {
        order_obj.insert("c".to_string(), json!(cloid));
    }
    json!({
        "type": "order",
        "orders": [Value::Object(order_obj)],
        "grouping": "na"
    })
}

fn encode_order_action_msgpack(orders: &[HyperliquidOrderWire]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(128 * orders.len().max(1));
    mp_write_map_len(&mut buf, 3);
    mp_write_str(&mut buf, "type");
    mp_write_str(&mut buf, "order");
    mp_write_str(&mut buf, "orders");
    mp_write_array_len(&mut buf, orders.len());
    for w in orders {
        let field_count = if w.cloid_hex.is_some() { 7 } else { 6 };
        mp_write_map_len(&mut buf, field_count);
        mp_write_str(&mut buf, "a");
        mp_write_uint(&mut buf, w.asset_id as u64);
        mp_write_str(&mut buf, "b");
        mp_write_bool(&mut buf, w.is_buy);
        mp_write_str(&mut buf, "p");
        mp_write_str(&mut buf, &w.limit_px);
        mp_write_str(&mut buf, "s");
        mp_write_str(&mut buf, &w.sz);
        mp_write_str(&mut buf, "r");
        mp_write_bool(&mut buf, w.reduce_only);
        mp_write_str(&mut buf, "t");
        mp_write_map_len(&mut buf, 1);
        mp_write_str(&mut buf, "limit");
        mp_write_map_len(&mut buf, 1);
        mp_write_str(&mut buf, "tif");
        mp_write_str(&mut buf, w.tif);
        if let Some(ref cloid) = w.cloid_hex {
            mp_write_str(&mut buf, "c");
            mp_write_str(&mut buf, cloid);
        }
    }
    mp_write_str(&mut buf, "grouping");
    mp_write_str(&mut buf, "na");
    buf
}

fn encode_cancel_action_msgpack(asset_id: u32, oid: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(48);
    mp_write_map_len(&mut buf, 2);
    mp_write_str(&mut buf, "type");
    mp_write_str(&mut buf, "cancel");
    mp_write_str(&mut buf, "cancels");
    mp_write_array_len(&mut buf, 1);
    mp_write_map_len(&mut buf, 2);
    mp_write_str(&mut buf, "a");
    mp_write_uint(&mut buf, asset_id as u64);
    mp_write_str(&mut buf, "o");
    mp_write_uint(&mut buf, oid);
    buf
}

fn mp_write_map_len(buf: &mut Vec<u8>, len: usize) {
    debug_assert!(len <= 15);
    buf.push(0x80 | (len as u8));
}

fn mp_write_array_len(buf: &mut Vec<u8>, len: usize) {
    if len <= 15 {
        buf.push(0x90 | (len as u8));
    } else {
        buf.push(0xdc);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    }
}

fn mp_write_bool(buf: &mut Vec<u8>, val: bool) {
    buf.push(if val { 0xc3 } else { 0xc2 });
}

fn mp_write_uint(buf: &mut Vec<u8>, val: u64) {
    if val <= 0x7f {
        buf.push(val as u8);
    } else if val <= 0xff {
        buf.push(0xcc);
        buf.push(val as u8);
    } else if val <= 0xffff {
        buf.push(0xcd);
        buf.extend_from_slice(&(val as u16).to_be_bytes());
    } else if val <= 0xffff_ffff {
        buf.push(0xce);
        buf.extend_from_slice(&(val as u32).to_be_bytes());
    } else {
        buf.push(0xcf);
        buf.extend_from_slice(&val.to_be_bytes());
    }
}

fn mp_write_str(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    let len = bytes.len();
    if len <= 31 {
        buf.push(0xa0 | (len as u8));
    } else if len <= 255 {
        buf.push(0xd9);
        buf.push(len as u8);
    } else {
        buf.push(0xda);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    }
    buf.extend_from_slice(bytes);
}
