//! Java: `acl/common/SigningAlgorithm.java` 全文
//!（tag `rocketmq-all-4.9.2`，17-24 行）。

/// Java: `SigningAlgorithm`（`SigningAlgorithm.java:20-24`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SigningAlgorithm {
    /// Java: `HmacSHA1`。
    HmacSha1,
    /// Java: `HmacSHA256`。
    HmacSha256,
    /// Java: `HmacMD5`。
    HmacMd5,
}

impl SigningAlgorithm {
    /// Java 侧 `algorithm.toString()`（`AclSigner.java:74,79`）即枚举名；
    /// 此处为其线名形态。
    pub fn name(self) -> &'static str {
        match self {
            SigningAlgorithm::HmacSha1 => "HmacSHA1",
            SigningAlgorithm::HmacSha256 => "HmacSHA256",
            SigningAlgorithm::HmacMd5 => "HmacMD5",
        }
    }

    /// Java: 默认算法（`AclSigner.DEFAULT_ALGORITHM = SigningAlgorithm.HmacSHA1`，
    /// `AclSigner.java:34`）。
    pub fn default_algorithm() -> Self {
        SigningAlgorithm::HmacSha1
    }
}

impl std::fmt::Display for SigningAlgorithm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn d6_signing_algorithm_names_match_java() {
        // Java: `SigningAlgorithm.java:21-23` 枚举名即 `Mac.getInstance` 算法名。
        assert_eq!(SigningAlgorithm::HmacSha1.name(), "HmacSHA1");
        assert_eq!(SigningAlgorithm::HmacSha256.name(), "HmacSHA256");
        assert_eq!(SigningAlgorithm::HmacMd5.name(), "HmacMD5");
        assert_eq!(SigningAlgorithm::default_algorithm(), SigningAlgorithm::HmacSha1);
    }
}
