//! Minimal runtime localization (Simplified Chinese / English) shared by the
//! core engine and both front-ends (GPUI desktop client and TUI).
//!
//! The language lives in a process-wide atomic so engine log lines and UI
//! strings follow the same setting without threading a `Lang` through every
//! call site. Front-ends persist the choice in `config.json`.

use std::sync::atomic::{AtomicU8, Ordering};

use punch_proto::{FilteringBehavior, MappingBehavior, NatType};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Lang {
    #[default]
    Zh,
    En,
}

impl Lang {
    pub fn code(self) -> &'static str {
        match self {
            Lang::Zh => "zh",
            Lang::En => "en",
        }
    }

    pub fn parse(input: &str) -> Option<Self> {
        match input.trim().to_ascii_lowercase().as_str() {
            "zh" | "zh-cn" | "zh_cn" | "cn" | "chinese" | "中文" => Some(Lang::Zh),
            "en" | "en-us" | "en_us" | "english" => Some(Lang::En),
            _ => None,
        }
    }

    pub fn toggle(self) -> Self {
        match self {
            Lang::Zh => Lang::En,
            Lang::En => Lang::Zh,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Lang::Zh => "中文",
            Lang::En => "EN",
        }
    }
}

static CURRENT: AtomicU8 = AtomicU8::new(0);

/// Current UI language (defaults to Chinese).
pub fn current() -> Lang {
    match CURRENT.load(Ordering::Relaxed) {
        1 => Lang::En,
        _ => Lang::Zh,
    }
}

pub fn set_current(lang: Lang) {
    CURRENT.store(
        match lang {
            Lang::Zh => 0,
            Lang::En => 1,
        },
        Ordering::Relaxed,
    );
}

pub fn is_zh() -> bool {
    current() == Lang::Zh
}

pub fn toggle() -> Lang {
    let next = current().toggle();
    set_current(next);
    next
}

/// Pick one of two static strings based on the current language.
pub fn tr(zh: &'static str, en: &'static str) -> &'static str {
    if is_zh() { zh } else { en }
}

/// Localized NAT type label.
pub fn nat_label(nat: NatType) -> &'static str {
    match (nat, is_zh()) {
        (NatType::FullCone, true) => "全锥型",
        (NatType::FullCone, false) => "Full Cone",
        (NatType::RestrictedCone, true) => "限制型",
        (NatType::RestrictedCone, false) => "Restricted Cone",
        (NatType::PortRestrictedCone, true) => "端口限制型",
        (NatType::PortRestrictedCone, false) => "Port-Restricted Cone",
        (NatType::Symmetric, true) => "对称型",
        (NatType::Symmetric, false) => "Symmetric",
        (NatType::Unknown, true) => "未知类型",
        (NatType::Unknown, false) => "Unknown",
    }
}

/// Localized NAT mapping-behavior label.
pub fn mapping_label(mapping: MappingBehavior) -> &'static str {
    match (mapping, is_zh()) {
        (MappingBehavior::EndpointIndependent, true) => "端点无关映射",
        (MappingBehavior::EndpointIndependent, false) => "Endpoint-Independent Mapping",
        (MappingBehavior::AddressDependent, true) => "地址相关映射",
        (MappingBehavior::AddressDependent, false) => "Address-Dependent Mapping",
        (MappingBehavior::Unknown, true) => "未知映射",
        (MappingBehavior::Unknown, false) => "Unknown Mapping",
    }
}

/// Localized NAT filtering-behavior label.
pub fn filtering_label(filtering: FilteringBehavior) -> &'static str {
    match (filtering, is_zh()) {
        (FilteringBehavior::EndpointIndependent, true) => "端点无关过滤",
        (FilteringBehavior::EndpointIndependent, false) => "Endpoint-Independent Filtering",
        (FilteringBehavior::AddressDependent, true) => "地址相关过滤",
        (FilteringBehavior::AddressDependent, false) => "Address-Dependent Filtering",
        (FilteringBehavior::AddressPortDependent, true) => "地址端口相关过滤",
        (FilteringBehavior::AddressPortDependent, false) => "Address-Port-Dependent Filtering",
        (FilteringBehavior::Unknown, true) => "未知过滤",
        (FilteringBehavior::Unknown, false) => "Unknown Filtering",
    }
}

/// Choose between a Chinese and an English `&str` expression.
#[macro_export]
macro_rules! t {
    ($zh:expr, $en:expr) => {
        if $crate::i18n::is_zh() { $zh } else { $en }
    };
}

/// Choose between a Chinese and an English format string.
#[macro_export]
macro_rules! tf {
    ($zh:literal, $en:literal $(, $arg:expr)* $(,)?) => {
        if $crate::i18n::is_zh() {
            format!($zh $(, $arg)*)
        } else {
            format!($en $(, $arg)*)
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn language_roundtrip_and_toggle() {
        assert_eq!(Lang::parse("EN"), Some(Lang::En));
        assert_eq!(Lang::parse("zh-CN"), Some(Lang::Zh));
        assert_eq!(Lang::parse("fr"), None);
        assert_eq!(Lang::En.toggle(), Lang::Zh);
        assert_eq!(Lang::Zh.toggle(), Lang::En);
    }
}
