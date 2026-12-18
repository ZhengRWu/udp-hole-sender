//! Editable single-line text field shared by the room-code box and the
//! server-address box.
//!
//! The model keeps the text as UTF-8 plus a byte-indexed caret and selection
//! anchor, and supports the editing operations a desktop input box is expected
//! to have: click / drag selection, Shift + arrows, Home / End, word jumps,
//! Backspace / Delete (with Ctrl for whole words), Ctrl+A / C / X / V.
//! Rendering is done on a GPUI canvas so the selection highlight and the caret
//! are drawn at exact glyph positions computed by the text shaper.

use std::cell::Cell;
use std::ops::Range;
use std::rc::Rc;

use gpui::prelude::*;
use gpui::{
    App, Bounds, Font, FontWeight, Pixels, SharedString, TextAlign, TextRun, Window, canvas, fill,
    font, point, px, rgb, rgba, size,
};
use punch_proto::signal::ROOM_ALPHABET;

use crate::theme::{ACCENT, MONO_FONT, TEXT, TEXT_3, UI_FONT};

/// Which input box a `TextField` belongs to. The kind determines character
/// filtering, maximum length and visual styling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldKind {
    /// 6-character room code: uppercase `ROOM_ALPHABET` characters only.
    Room,
    /// Signaling server URL: printable non-whitespace characters, max 256.
    Server,
}

impl FieldKind {
    pub fn max_chars(self) -> usize {
        match self {
            FieldKind::Room => 6,
            FieldKind::Server => 256,
        }
    }

    /// Normalise one typed / pasted character; `None` means the field rejects it.
    pub fn normalize_char(self, ch: char) -> Option<char> {
        match self {
            FieldKind::Room => {
                if !ch.is_ascii() {
                    return None;
                }
                let up = ch.to_ascii_uppercase() as u8;
                ROOM_ALPHABET.contains(&up).then_some(up as char)
            }
            FieldKind::Server => (!ch.is_control() && !ch.is_whitespace()).then_some(ch),
        }
    }
}

fn prev_boundary(s: &str, i: usize) -> usize {
    let mut j = i.min(s.len());
    while j > 0 {
        j -= 1;
        if s.is_char_boundary(j) {
            return j;
        }
    }
    0
}

fn next_boundary(s: &str, i: usize) -> usize {
    let mut j = i.min(s.len());
    if j >= s.len() {
        return s.len();
    }
    j += 1;
    while j < s.len() && !s.is_char_boundary(j) {
        j += 1;
    }
    j
}

fn floor_boundary(s: &str, mut i: usize) -> usize {
    i = i.min(s.len());
    while i > 0 && !s.is_char_boundary(i) {
        i -= 1;
    }
    i
}

fn is_word_char(ch: char) -> bool {
    ch.is_alphanumeric()
}

fn word_left_boundary(s: &str, pos: usize) -> usize {
    let mut i = floor_boundary(s, pos);
    while i > 0 {
        let prev = prev_boundary(s, i);
        if is_word_char(s[prev..i].chars().next().unwrap_or(' ')) {
            break;
        }
        i = prev;
    }
    while i > 0 {
        let prev = prev_boundary(s, i);
        if !is_word_char(s[prev..i].chars().next().unwrap_or(' ')) {
            break;
        }
        i = prev;
    }
    i
}

fn word_right_boundary(s: &str, pos: usize) -> usize {
    let mut i = floor_boundary(s, pos);
    while i < s.len() {
        let ch = s[i..].chars().next().unwrap_or(' ');
        if is_word_char(ch) {
            break;
        }
        i = next_boundary(s, i);
    }
    while i < s.len() {
        let ch = s[i..].chars().next().unwrap_or(' ');
        if !is_word_char(ch) {
            break;
        }
        i = next_boundary(s, i);
    }
    i
}

/// Text, caret and selection state of a single-line input box.
#[derive(Clone, Debug, Default)]
pub struct TextField {
    text: String,
    /// Byte offset of the caret.
    cursor: usize,
    /// Byte offset where the current selection started. `None` or equal to
    /// `cursor` means there is no selection.
    anchor: Option<usize>,
}

impl TextField {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    pub fn cursor(&self) -> usize {
        self.cursor
    }

    /// Selected byte range, if any.
    pub fn selection(&self) -> Option<Range<usize>> {
        let anchor = self.anchor?;
        if anchor == self.cursor {
            None
        } else if anchor < self.cursor {
            Some(anchor..self.cursor)
        } else {
            Some(self.cursor..anchor)
        }
    }

    pub fn selected_text(&self) -> Option<&str> {
        self.selection().map(|r| &self.text[r])
    }

    /// Replace the whole content and put the caret at the end.
    pub fn set_text(&mut self, text: impl Into<String>) {
        self.text = text.into();
        self.cursor = self.text.len();
        self.anchor = None;
    }

    pub fn clear(&mut self) {
        self.text.clear();
        self.cursor = 0;
        self.anchor = None;
    }

    pub fn select_all(&mut self) {
        self.anchor = Some(0);
        self.cursor = self.text.len();
    }

    /// Place the caret (plain click) or extend the selection from the previous
    /// caret position (Shift + click). After a plain click the caret itself is
    /// used as the drag anchor so dragging can select a range.
    pub fn click(&mut self, pos: usize, extend: bool) {
        let pos = floor_boundary(&self.text, pos);
        if extend {
            if self.anchor.is_none() {
                self.anchor = Some(self.cursor);
            }
            self.cursor = pos;
        } else {
            self.cursor = pos;
            self.anchor = Some(pos);
        }
    }

    /// Move the caret while keeping the selection anchor in place (mouse drag).
    pub fn drag_to(&mut self, pos: usize) {
        let pos = floor_boundary(&self.text, pos);
        if self.anchor.is_none() {
            self.anchor = Some(self.cursor);
        }
        self.cursor = pos;
    }

    pub fn insert_char(&mut self, ch: char, kind: FieldKind) -> bool {
        match kind.normalize_char(ch) {
            Some(ch) => self.insert_filtered(&ch.to_string(), kind),
            None => false,
        }
    }

    pub fn insert_str(&mut self, raw: &str, kind: FieldKind) -> bool {
        let filtered: String = raw.chars().filter_map(|c| kind.normalize_char(c)).collect();
        if filtered.is_empty() {
            return false;
        }
        self.insert_filtered(&filtered, kind)
    }

    /// Replace the selection (or insert at the caret) with already-filtered
    /// text, truncating it to the field's remaining character budget.
    fn insert_filtered(&mut self, filtered: &str, kind: FieldKind) -> bool {
        let range = self.selection().unwrap_or(self.cursor..self.cursor);
        let before = &self.text[..range.start];
        let after = &self.text[range.end..];
        let remaining = kind
            .max_chars()
            .saturating_sub(before.chars().count() + after.chars().count());
        if remaining == 0 {
            return false;
        }
        let inserted: String = filtered.chars().take(remaining).collect();
        if inserted.is_empty() {
            return false;
        }
        let mut next = String::with_capacity(before.len() + inserted.len() + after.len());
        next.push_str(before);
        next.push_str(&inserted);
        next.push_str(after);
        self.cursor = before.len() + inserted.len();
        self.text = next;
        self.anchor = None;
        true
    }

    fn delete_selection(&mut self) -> bool {
        let Some(range) = self.selection() else {
            return false;
        };
        self.text.replace_range(range.clone(), "");
        self.cursor = range.start;
        self.anchor = None;
        true
    }

    /// Remove the selected text, or the character before the caret.
    pub fn backspace(&mut self, _kind: FieldKind) -> bool {
        if self.delete_selection() {
            return true;
        }
        if self.cursor == 0 {
            return false;
        }
        let start = prev_boundary(&self.text, self.cursor);
        self.text.replace_range(start..self.cursor, "");
        self.cursor = start;
        true
    }

    /// Remove the selected text, or the character after the caret.
    pub fn delete_forward(&mut self) -> bool {
        if self.delete_selection() {
            return true;
        }
        if self.cursor >= self.text.len() {
            return false;
        }
        let end = next_boundary(&self.text, self.cursor);
        self.text.replace_range(self.cursor..end, "");
        true
    }

    pub fn delete_word_back(&mut self) -> bool {
        if self.delete_selection() {
            return true;
        }
        if self.cursor == 0 {
            return false;
        }
        let start = word_left_boundary(&self.text, self.cursor);
        if start == self.cursor {
            return false;
        }
        self.text.replace_range(start..self.cursor, "");
        self.cursor = start;
        true
    }

    pub fn delete_word_forward(&mut self) -> bool {
        if self.delete_selection() {
            return true;
        }
        if self.cursor >= self.text.len() {
            return false;
        }
        let end = word_right_boundary(&self.text, self.cursor);
        if end == self.cursor {
            return false;
        }
        self.text.replace_range(self.cursor..end, "");
        true
    }

    /// Cut the selection, returning the removed text.
    pub fn cut(&mut self) -> Option<String> {
        let text = self.selected_text()?.to_string();
        self.delete_selection();
        Some(text)
    }

    fn move_to(&mut self, pos: usize, extend: bool) {
        let pos = floor_boundary(&self.text, pos);
        if extend {
            if self.anchor.is_none() {
                self.anchor = Some(self.cursor);
            }
        } else {
            self.anchor = None;
        }
        self.cursor = pos;
    }

    pub fn move_left(&mut self, extend: bool) {
        if !extend {
            if let Some(sel) = self.selection() {
                self.cursor = sel.start;
                self.anchor = None;
                return;
            }
        }
        let pos = prev_boundary(&self.text, self.cursor);
        self.move_to(pos, extend);
    }

    pub fn move_right(&mut self, extend: bool) {
        if !extend {
            if let Some(sel) = self.selection() {
                self.cursor = sel.end;
                self.anchor = None;
                return;
            }
        }
        let pos = next_boundary(&self.text, self.cursor);
        self.move_to(pos, extend);
    }

    pub fn move_word_left(&mut self, extend: bool) {
        if !extend {
            if let Some(sel) = self.selection() {
                self.cursor = sel.start;
                self.anchor = None;
                return;
            }
        }
        let pos = word_left_boundary(&self.text, self.cursor);
        self.move_to(pos, extend);
    }

    pub fn move_word_right(&mut self, extend: bool) {
        if !extend {
            if let Some(sel) = self.selection() {
                self.cursor = sel.end;
                self.anchor = None;
                return;
            }
        }
        let pos = word_right_boundary(&self.text, self.cursor);
        self.move_to(pos, extend);
    }

    pub fn move_home(&mut self, extend: bool) {
        self.move_to(0, extend);
    }

    pub fn move_end(&mut self, extend: bool) {
        let end = self.text.len();
        self.move_to(end, extend);
    }
}

// ---------------------------------------------------------------------------
// Rendering + pointer geometry
// ---------------------------------------------------------------------------

/// Where the last painted field ended up on screen. Written by the canvas
/// painter and read by mouse handlers so clicks map to the right caret index
/// even after layout changes or horizontal scrolling.
#[derive(Clone, Default)]
pub struct FieldGeometry {
    origin_x: Rc<Cell<f32>>,
    origin_y: Rc<Cell<f32>>,
    width: Rc<Cell<f32>>,
    scroll_x: Rc<Cell<f32>>,
}

impl FieldGeometry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Map a window-space pointer x to a caret byte index in `text`.
    pub fn hit_index(
        &self,
        kind: FieldKind,
        text: &str,
        window: &Window,
        pointer_x: Pixels,
    ) -> usize {
        if text.is_empty() {
            return 0;
        }
        let line = shape_line(window, kind, text);
        let local = pointer_x.as_f32() - self.origin_x.get() + self.scroll_x.get();
        let local = local.clamp(0.0, line.width().as_f32());
        let idx = line.closest_index_for_x(px(local)).min(text.len());
        floor_boundary(text, idx)
    }
}

struct FieldVisual {
    family: &'static str,
    size: f32,
    weight: FontWeight,
    color: u32,
    placeholder: &'static str,
    placeholder_size: f32,
    placeholder_color: u32,
}

fn field_visual(kind: FieldKind) -> FieldVisual {
    match kind {
        FieldKind::Room => FieldVisual {
            family: MONO_FONT,
            size: 14.5,
            weight: FontWeight::SEMIBOLD,
            color: TEXT,
            placeholder: punch_core::i18n::tr(
                "输入 6 位房间码，如 AB2CD3",
                "Enter 6-character room code, e.g. AB2CD3",
            ),
            placeholder_size: 12.5,
            placeholder_color: TEXT_3,
        },
        FieldKind::Server => FieldVisual {
            family: MONO_FONT,
            size: 13.0,
            weight: FontWeight::NORMAL,
            color: TEXT,
            placeholder: "ws://example.com:9700/ws",
            placeholder_size: 13.0,
            placeholder_color: TEXT_3,
        },
    }
}

fn field_font(kind: FieldKind) -> Font {
    let visual = field_visual(kind);
    let mut f = font(visual.family);
    f.weight = visual.weight;
    f
}

fn shape_line(window: &Window, kind: FieldKind, text: &str) -> gpui::ShapedLine {
    let visual = field_visual(kind);
    let shared: SharedString = text.to_string().into();
    let run = TextRun {
        len: shared.len(),
        font: field_font(kind),
        color: rgb(visual.color).into(),
        ..TextRun::default()
    };
    window
        .text_system()
        .shape_line(shared, px(visual.size), &[run], None)
}

/// Snapshot of everything the field painter needs for one frame.
pub struct FieldPaint {
    pub kind: FieldKind,
    pub focused: bool,
    pub show_caret: bool,
    pub text: SharedString,
    pub selection: Option<Range<usize>>,
    pub cursor: usize,
}

/// Build the canvas element that paints the text, selection highlight and caret.
pub fn field_element(paint: FieldPaint, geom: FieldGeometry) -> impl IntoElement {
    let paint_geom = geom.clone();
    canvas(
        move |bounds, _window, _cx| {
            geom.origin_x.set(bounds.origin.x.as_f32());
            geom.origin_y.set(bounds.origin.y.as_f32());
            geom.width.set(bounds.size.width.as_f32());
        },
        move |bounds, (), window, cx| paint_field(&paint, &paint_geom, bounds, window, cx),
    )
    .size_full()
}

fn paint_field(
    paint: &FieldPaint,
    geom: &FieldGeometry,
    bounds: Bounds<Pixels>,
    window: &mut Window,
    cx: &mut App,
) {
    let view_w = bounds.size.width.as_f32();
    let line_height = bounds.size.height;
    let visual = field_visual(paint.kind);

    let caret_x: f32;
    let ascent: Pixels;
    let descent: Pixels;

    if paint.text.is_empty() {
        // Placeholder text.
        let placeholder: SharedString = visual.placeholder.into();
        let run = TextRun {
            len: placeholder.len(),
            font: font(UI_FONT),
            color: rgb(visual.placeholder_color).into(),
            ..TextRun::default()
        };
        let ph_line = window.text_system().shape_line(
            placeholder,
            px(visual.placeholder_size),
            &[run],
            None,
        );
        let _ = ph_line.paint(bounds.origin, line_height, TextAlign::Left, None, window, cx);
        geom.scroll_x.set(0.0);
        caret_x = 0.0;
        ascent = ph_line.ascent;
        descent = ph_line.descent;
    } else {
        let line = shape_line(window, paint.kind, &paint.text);
        let cursor = floor_boundary(&paint.text, paint.cursor);
        let cursor_x = line.x_for_index(cursor).as_f32();

        // Horizontal scroll: keep the caret visible with a small margin.
        let margin = 4.0f32;
        let mut scroll = geom.scroll_x.get();
        let max_scroll = (line.width().as_f32() + margin - view_w).max(0.0);
        if cursor_x + margin - scroll > view_w {
            scroll = cursor_x + margin - view_w;
        }
        if cursor_x - scroll < margin && scroll > 0.0 {
            scroll = (cursor_x - margin).max(0.0);
        }
        let scroll = scroll.clamp(0.0, max_scroll);
        geom.scroll_x.set(scroll);

        let sel_h = line.ascent + line.descent + px(2.);
        let sel_y = bounds.origin.y + (line_height - sel_h) * 0.5;

        if paint.focused {
            if let Some(sel) = &paint.selection {
                let x0 = line
                    .x_for_index(floor_boundary(&paint.text, sel.start))
                    .as_f32();
                let x1 = line
                    .x_for_index(floor_boundary(&paint.text, sel.end))
                    .as_f32();
                if x1 > x0 {
                    let left = (x0 - scroll).max(0.0);
                    let right = (x1 - scroll).min(view_w);
                    if right > left {
                        let rect = Bounds::new(
                            point(bounds.origin.x + px(left), sel_y),
                            size(px(right - left), sel_h),
                        );
                        window.paint_quad(fill(rect, rgba(0x2DD4BF66)));
                    }
                }
            }
        }

        let origin = point(bounds.origin.x - px(scroll), bounds.origin.y);
        let _ = line.paint(origin, line_height, TextAlign::Left, None, window, cx);

        caret_x = cursor_x - scroll;
        ascent = line.ascent;
        descent = line.descent;
    }

    if paint.focused && paint.show_caret {
        let caret_h = ascent + descent + px(2.);
        let caret_y = bounds.origin.y + (line_height - caret_h) * 0.5;
        let max_x = bounds.origin.x + bounds.size.width - px(1.6);
        let x = (bounds.origin.x + px(caret_x) - px(0.8)).clamp(bounds.origin.x, max_x);
        let rect = Bounds::new(point(x, caret_y), size(px(1.6), caret_h));
        window.paint_quad(fill(rect, rgb(ACCENT)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_field_uppercases_filters_and_limits() {
        let mut f = TextField::new();
        assert!(f.insert_str("ab0o-1i 23x", FieldKind::Room));
        assert_eq!(f.text(), "AB23X");
        assert_eq!(f.cursor(), 5);
        assert!(f.insert_char('z', FieldKind::Room));
        assert_eq!(f.text(), "AB23XZ");
        // Limit reached: extra input is rejected without changing the text.
        assert!(!f.insert_char('Q', FieldKind::Room));
        assert_eq!(f.text(), "AB23XZ");
    }

    #[test]
    fn server_field_rejects_whitespace_and_control() {
        let mut f = TextField::new();
        assert!(f.insert_str(" ws://a b\tc\n", FieldKind::Server));
        assert_eq!(f.text(), "ws://abc");
    }

    #[test]
    fn edits_at_caret_and_replaces_selection() {
        let mut f = TextField::new();
        f.insert_str("ws://a:1/ws", FieldKind::Server);
        let mid = f.text().find('a').unwrap();
        f.click(mid, false);
        assert!(f.insert_char('X', FieldKind::Server));
        assert_eq!(f.text(), "ws://Xa:1/ws");
        assert_eq!(f.cursor(), mid + 1);

        // Select "Xa" by clicking then dragging, type to replace it.
        f.click(mid, false);
        f.drag_to(mid + 2);
        assert_eq!(f.selected_text(), Some("Xa"));
        assert!(f.insert_str("host", FieldKind::Server));
        assert_eq!(f.text(), "ws://host:1/ws");
        assert_eq!(f.cursor(), mid + 4);
    }

    #[test]
    fn backspace_and_delete_respect_caret_and_selection() {
        let mut f = TextField::new();
        f.insert_str("ABCD", FieldKind::Room);
        f.click(2, false);
        assert!(f.backspace(FieldKind::Room));
        assert_eq!(f.text(), "ACD");
        assert_eq!(f.cursor(), 1);

        f.click(f.text().len(), false);
        assert!(!f.delete_forward());
        f.click(0, false);
        assert!(f.delete_forward());
        assert_eq!(f.text(), "CD");

        f.select_all();
        assert_eq!(f.cut().as_deref(), Some("CD"));
        assert_eq!(f.text(), "");
        assert_eq!(f.cursor(), 0);
    }

    #[test]
    fn shift_arrows_select_and_typing_replaces() {
        let mut f = TextField::new();
        f.insert_str("ABCD", FieldKind::Room);
        f.move_home(false);
        f.move_right(true);
        f.move_right(true);
        assert_eq!(f.selected_text(), Some("AB"));
        // Shift+Left shrinks the selection from its right edge.
        f.move_left(true);
        assert_eq!(f.selected_text(), Some("A"));
        f.move_right(true);
        assert_eq!(f.selected_text(), Some("AB"));
        assert!(f.insert_char('x', FieldKind::Room));
        assert_eq!(f.text(), "XCD");
        assert_eq!(f.cursor(), 1);

        // A plain arrow collapses the selection to its edge.
        f.insert_str("AB", FieldKind::Room);
        f.move_home(false);
        f.move_right(true);
        f.move_right(true);
        f.move_left(false);
        assert_eq!(f.selection(), None);
        assert_eq!(f.cursor(), 0);
    }

    #[test]
    fn word_navigation_and_deletion() {
        let mut f = TextField::new();
        f.insert_str("ws://host:9700/ws", FieldKind::Server);
        f.move_word_left(false);
        assert_eq!(f.cursor(), f.text().len() - 2);
        f.move_word_left(false);
        assert_eq!(&f.text()[f.cursor()..], "9700/ws");
        f.move_word_left(false);
        assert_eq!(&f.text()[f.cursor()..], "host:9700/ws");
        f.move_end(false);
        assert!(f.delete_word_back());
        assert_eq!(f.text(), "ws://host:9700/");
        assert!(f.delete_word_back());
        assert_eq!(f.text(), "ws://host:");
    }

    #[test]
    fn multi_byte_characters_keep_boundaries() {
        let mut f = TextField::new();
        f.insert_str("a中b", FieldKind::Server);
        assert_eq!(f.text(), "a中b");
        f.click(1, false);
        f.move_right(true);
        assert_eq!(f.selected_text(), Some("中"));
        // Deleting the selection removes the whole multi-byte character.
        assert!(f.delete_forward());
        assert_eq!(f.text(), "ab");
        assert_eq!(f.cursor(), 1);

        f.insert_str("中文", FieldKind::Server);
        assert_eq!(f.text(), "a中文b");
        // Caret between 中 and 文 (after the 3-byte 中).
        f.click(4, false);
        assert!(f.backspace(FieldKind::Server));
        assert_eq!(f.text(), "a文b");
    }
}
