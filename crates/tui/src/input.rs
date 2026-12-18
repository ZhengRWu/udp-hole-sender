//! Minimal single-line text input used by the TUI modals.
//!
//! Room codes are uppercased, filtered to ASCII alphanumerics and limited to
//! 6 characters while typing; free-form fields accept any non-control char.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputKind {
    Room,
    Text,
}

#[derive(Clone, Debug)]
pub struct TextInput {
    kind: InputKind,
    value: String,
    /// Byte offset of the caret (always on a char boundary).
    cursor: usize,
}

impl TextInput {
    pub fn new(kind: InputKind, initial: &str) -> Self {
        let mut input = Self {
            kind,
            value: String::new(),
            cursor: 0,
        };
        input.insert_str(initial);
        input
    }

    pub fn value(&self) -> &str {
        &self.value
    }

    fn max_chars(&self) -> Option<usize> {
        matches!(self.kind, InputKind::Room).then_some(6)
    }

    fn accept(&self, c: char) -> Option<char> {
        if c.is_control() {
            return None;
        }
        match self.kind {
            InputKind::Room => {
                let up = c.to_ascii_uppercase();
                up.is_ascii_alphanumeric().then_some(up)
            }
            InputKind::Text => Some(c),
        }
    }

    pub fn insert_char(&mut self, c: char) {
        let Some(c) = self.accept(c) else {
            return;
        };
        if let Some(max) = self.max_chars() {
            if self.value.chars().count() >= max {
                return;
            }
        }
        self.value.insert(self.cursor, c);
        self.cursor += c.len_utf8();
    }

    pub fn insert_str(&mut self, text: &str) {
        for c in text.chars() {
            if matches!(c, '\r' | '\n' | '\t') {
                if self.kind == InputKind::Text && !self.value[..self.cursor].ends_with(' ') {
                    self.insert_char(' ');
                }
                continue;
            }
            self.insert_char(c);
        }
    }

    pub fn backspace(&mut self) {
        if self.cursor == 0 {
            return;
        }
        let prev = self.value[..self.cursor]
            .char_indices()
            .next_back()
            .map(|(i, _)| i)
            .unwrap_or(0);
        self.value.replace_range(prev..self.cursor, "");
        self.cursor = prev;
    }

    pub fn delete(&mut self) {
        if self.cursor >= self.value.len() {
            return;
        }
        let next = self.cursor
            + self.value[self.cursor..]
                .chars()
                .next()
                .map(|c| c.len_utf8())
                .unwrap_or(0);
        self.value.replace_range(self.cursor..next, "");
    }

    pub fn move_left(&mut self) {
        if self.cursor == 0 {
            return;
        }
        self.cursor = self.value[..self.cursor]
            .char_indices()
            .next_back()
            .map(|(i, _)| i)
            .unwrap_or(0);
    }

    pub fn move_right(&mut self) {
        if self.cursor >= self.value.len() {
            return;
        }
        self.cursor += self.value[self.cursor..]
            .chars()
            .next()
            .map(|c| c.len_utf8())
            .unwrap_or(0);
    }

    pub fn move_home(&mut self) {
        self.cursor = 0;
    }

    pub fn move_end(&mut self) {
        self.cursor = self.value.len();
    }

    pub fn clear(&mut self) {
        self.value.clear();
        self.cursor = 0;
    }

    /// Slice of the value that fits in `width` cells with the caret visible.
    /// Returns `(shown_text, caret_column)` where the column is in chars and
    /// may equal `shown_text.chars().count()` (caret at the end).
    pub fn visible(&self, width: usize) -> (String, usize) {
        let chars: Vec<char> = self.value.chars().collect();
        let cur = self.value[..self.cursor].chars().count();
        let view_w = width.max(2);
        if chars.len() < view_w {
            return (self.value.clone(), cur);
        }
        let start = if cur >= view_w { cur - view_w + 1 } else { 0 };
        let shown: String = chars.iter().skip(start).take(view_w - 1).collect();
        let col = cur - start;
        (shown, col)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_input_filters_and_uppercases() {
        let mut input = TextInput::new(InputKind::Room, "ab-c 12xyz9");
        assert_eq!(input.value(), "ABC12X");
        input.backspace();
        input.insert_char('9');
        assert_eq!(input.value(), "ABC129");
        input.insert_char('z');
        assert_eq!(input.value(), "ABC129");
    }

    #[test]
    fn text_editing_and_cursor() {
        let mut input = TextInput::new(InputKind::Text, "hello world");
        input.move_home();
        input.move_right();
        input.insert_char('X');
        assert_eq!(input.value(), "hXello world");
        input.backspace();
        assert_eq!(input.value(), "hello world");
        input.move_end();
        input.delete();
        assert_eq!(input.value(), "hello world");
        input.move_left();
        input.delete();
        assert_eq!(input.value(), "hello worl");
        input.insert_str("\n\tdone");
        assert_eq!(input.value(), "hello worl done");
    }

    #[test]
    fn visible_window_follows_cursor() {
        let mut input = TextInput::new(InputKind::Text, "0123456789");
        let (shown, col) = input.visible(5);
        assert_eq!(shown, "6789");
        assert_eq!(col, 4);
        input.move_home();
        let (shown, col) = input.visible(5);
        assert_eq!(shown, "0123");
        assert_eq!(col, 0);
    }
}
