//! Dark dashboard palette and small reusable presentational helpers, styled
//! after the reference screenshot: near-black canvas, soft charcoal cards,
//! 1px low-contrast borders and restrained teal / blue / amber accents.

use gpui::{Div, FontWeight, SharedString, div, prelude::*, px, rgb};

pub const BG_APP: u32 = 0x0B0D10;
pub const BG_SIDEBAR: u32 = 0x080A0C;
pub const BG_CARD: u32 = 0x111419;
pub const BG_CARD_ALT: u32 = 0x0E1115;
pub const BG_INPUT: u32 = 0x0A0D10;
pub const BG_HOVER: u32 = 0x171C22;
pub const BORDER: u32 = 0x232930;
pub const BORDER_SOFT: u32 = 0x1A1F25;
pub const TEXT: u32 = 0xE8EEF4;
pub const TEXT_2: u32 = 0x9AA6B2;
pub const TEXT_3: u32 = 0x687482;

pub const ACCENT: u32 = 0x2DD4BF;
pub const ACCENT_SOFT: u32 = 0x99F6E4;
pub const ACCENT_BG: u32 = 0x0F2E2D;
pub const ACCENT_BORDER: u32 = 0x1E5A56;

pub const GREEN: u32 = 0x3DDC97;
pub const GREEN_BG: u32 = 0x0F2A21;

pub const BLUE: u32 = 0x60A5FA;
pub const BLUE_BG: u32 = 0x121F33;
pub const BLUE_BORDER: u32 = 0x233B5C;

pub const AMBER: u32 = 0xF5B638;
pub const AMBER_TEXT: u32 = 0xFCD34D;
pub const AMBER_BG: u32 = 0x2A1E0B;
pub const AMBER_CARD: u32 = 0x18130B;
pub const AMBER_BORDER: u32 = 0x6B4E18;

pub const RED: u32 = 0xF87171;
pub const RED_BG: u32 = 0x2A1417;
pub const RED_BORDER: u32 = 0x5C2A2F;

pub const PURPLE: u32 = 0xA78BFA;
pub const PURPLE_BG: u32 = 0x1D1830;

pub const MONO_FONT: &str = "Consolas";
pub const UI_FONT: &str = "Microsoft YaHei UI";

pub fn card() -> Div {
    div()
        .flex()
        .flex_col()
        .bg(rgb(BG_CARD))
        .border_1()
        .border_color(rgb(BORDER))
        .rounded(px(12.))
}

pub fn dot(color: u32, size: f32) -> Div {
    div()
        .flex_none()
        .w(px(size))
        .h(px(size))
        .rounded_full()
        .bg(rgb(color))
}

pub fn pill(text: impl Into<SharedString>, fg: u32, bg: u32) -> Div {
    div()
        .flex_none()
        .flex()
        .items_center()
        .px(px(8.))
        .py(px(2.))
        .rounded(px(5.))
        .bg(rgb(bg))
        .text_color(rgb(fg))
        .text_size(px(10.5))
        .line_height(px(15.))
        .font_weight(FontWeight::SEMIBOLD)
        .child(text.into())
}

pub fn icon_tile(glyph: &'static str, fg: u32, bg: u32, size: f32, radius: f32, font: f32) -> Div {
    div()
        .flex_none()
        .flex()
        .items_center()
        .justify_center()
        .w(px(size))
        .h(px(size))
        .rounded(px(radius))
        .bg(rgb(bg))
        .text_color(rgb(fg))
        .text_size(px(font))
        .line_height(px(font + 2.))
        .font_weight(FontWeight::BOLD)
        .font_family(UI_FONT)
        .child(glyph)
}

/// Label/value row used by the sidebar tree.
pub fn info_row(
    glyph: &'static str,
    fg: u32,
    bg: u32,
    title: &'static str,
    value: String,
    value_color: u32,
) -> Div {
    div()
        .flex()
        .items_center()
        .gap(px(8.))
        .px(px(12.))
        .py(px(4.))
        .child(icon_tile(glyph, fg, bg, 22.0, 6.0, 11.0))
        .child(
            div()
                .flex_none()
                .w(px(64.))
                .text_size(px(11.5))
                .text_color(rgb(TEXT_3))
                .child(title),
        )
        .child(
            div()
                .flex_1()
                .min_w(px(0.))
                .truncate()
                .text_size(px(12.))
                .text_color(rgb(value_color))
                .child(value),
        )
}

pub fn key_value_row(label: &'static str, value: String, value_color: u32, mono: bool) -> Div {
    let mut value_el = div()
        .flex_1()
        .min_w(px(0.))
        .truncate()
        .text_size(px(11.5))
        .text_color(rgb(value_color))
        .child(value);
    if mono {
        value_el = value_el.font_family(MONO_FONT).text_size(px(11.));
    }
    div()
        .flex()
        .items_center()
        .justify_between()
        .gap(px(12.))
        .py(px(4.))
        .child(
            div()
                .flex_none()
                .text_size(px(11.5))
                .text_color(rgb(TEXT_3))
                .child(label),
        )
        .child(value_el)
}
