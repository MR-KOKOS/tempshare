use fontdue::{Font, FontSettings, Metrics};
use std::collections::HashMap;

const HACK_TTF: &[u8] = include_bytes!("../assets/Hack-Regular.ttf");

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Color {
    pub r: u8,
    pub g: u8,
    pub b: u8,
    pub a: u8,
}

impl Color {
    pub const fn rgb(r: u8, g: u8, b: u8) -> Self {
        Self { r, g, b, a: 255 }
    }
    pub const fn rgba(r: u8, g: u8, b: u8, a: u8) -> Self {
        Self { r, g, b, a }
    }
    pub fn with_alpha(self, alpha: f32) -> Self {
        Self {
            a: (alpha.clamp(0.0, 1.0) * 255.0).round() as u8,
            ..self
        }
    }
    #[inline]
    pub const fn to_u32(self) -> u32 {
        ((self.r as u32) << 16) | ((self.g as u32) << 8) | (self.b as u32)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Pos {
    pub x: f32,
    pub y: f32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Rect {
    pub x: f32,
    pub y: f32,
    pub w: f32,
    pub h: f32,
}

impl Rect {
    pub const fn new(x: f32, y: f32, w: f32, h: f32) -> Self {
        Self { x, y, w, h }
    }
    pub fn right(self) -> f32 {
        self.x + self.w
    }
    pub fn bottom(self) -> f32 {
        self.y + self.h
    }
    pub fn center_x(self) -> f32 {
        self.x + self.w * 0.5
    }
    pub fn center_y(self) -> f32 {
        self.y + self.h * 0.5
    }
    pub fn contains(self, p: Pos) -> bool {
        p.x >= self.x && p.x < self.right() && p.y >= self.y && p.y < self.bottom()
    }
    pub fn expand(self, d: f32) -> Self {
        Self::new(self.x - d, self.y - d, self.w + 2.0 * d, self.h + 2.0 * d)
    }
    pub fn intersect(self, other: Self) -> Self {
        let x0 = self.x.max(other.x);
        let y0 = self.y.max(other.y);
        let x1 = self.right().min(other.right()).max(x0);
        let y1 = self.bottom().min(other.bottom()).max(y0);
        Self::new(x0, y0, x1 - x0, y1 - y0)
    }
}

struct CachedGlyph {
    metrics: Metrics,
    bitmap: Vec<u8>,
}

pub struct FontAtlas {
    font: Font,
    cache: HashMap<(char, u16), CachedGlyph>,
}

impl FontAtlas {
    pub fn new() -> Self {
        let font = Font::from_bytes(HACK_TTF, FontSettings::default())
            .expect("embedded Hack-Regular.ttf is valid");
        Self {
            font,
            cache: HashMap::with_capacity(256),
        }
    }

    /// Physical pixel size bucket (0.25 px resolution) for glyph cache lookup.
    fn px_key(px: f32) -> u16 {
        (px * 4.0).round().clamp(4.0, 2000.0) as u16
    }

    pub fn line_metrics(&self, px: f32) -> (f32, f32) {
        if let Some(lm) = self.font.horizontal_line_metrics(px) {
            (lm.ascent, lm.new_line_size.ceil())
        } else {
            (px * 0.8, (px * 1.35).ceil())
        }
    }

    pub fn has_glyph(&self, ch: char) -> bool {
        self.font.lookup_glyph_index(ch) != 0
    }

    fn glyph(&mut self, ch: char, px: f32) -> &CachedGlyph {
        let resolved = if !ch.is_whitespace() && !self.has_glyph(ch) {
            '?'
        } else {
            ch
        };
        let key = (resolved, Self::px_key(px));
        self.cache.entry(key).or_insert_with(|| {
            let (metrics, bitmap) = self.font.rasterize(resolved, px);
            CachedGlyph { metrics, bitmap }
        })
    }

    pub fn char_advance(&mut self, ch: char, size: f32, scale: f32) -> f32 {
        let px = size * scale;
        self.glyph(ch, px).metrics.advance_width / scale
    }

    pub fn measure_text(&mut self, text: &str, size: f32, scale: f32) -> f32 {
        let px = size * scale;
        let mut width = 0.0;
        for ch in text.chars() {
            width += self.glyph(ch, px).metrics.advance_width / scale;
        }
        width
    }

    pub fn line_height(&self, size: f32, scale: f32) -> f32 {
        let (_, lh) = self.line_metrics(size * scale);
        lh / scale
    }

    /// Truncates `text` to fit within `max_width` logical px, appending `…` if needed.
    pub fn truncate(
        &mut self,
        text: &str,
        size: f32,
        scale: f32,
        max_width: f32,
    ) -> (String, bool) {
        if self.measure_text(text, size, scale) <= max_width {
            return (text.to_owned(), false);
        }
        let ell_w = self.char_advance('…', size, scale);
        let budget = (max_width - ell_w).max(0.0);
        let mut out = String::new();
        let mut w = 0.0;
        for ch in text.chars() {
            let cw = self.char_advance(ch, size, scale);
            if w + cw > budget {
                break;
            }
            out.push(ch);
            w += cw;
        }
        while out.ends_with(' ') {
            out.pop();
        }
        out.push('…');
        (out, true)
    }

    /// Word-wraps `text` into at most `max_rows` lines (or unlimited if `max_rows == 0`).
    /// Returns `(lines, elided)`.
    pub fn wrap(
        &mut self,
        text: &str,
        size: f32,
        scale: f32,
        max_width: f32,
        max_rows: usize,
    ) -> (Vec<String>, bool) {
        let max_width = max_width.max(20.0);
        let mut lines = Vec::new();
        let mut elided = false;

        for raw_para in text.split('\n') {
            if raw_para.is_empty() {
                if max_rows > 0 && lines.len() >= max_rows {
                    elided = true;
                    break;
                }
                lines.push(String::new());
                continue;
            }
            let mut cur = String::new();
            let mut cur_w = 0.0;
            let space_w = self.char_advance(' ', size, scale);

            for word in raw_para.split(' ') {
                let word_w = self.measure_text(word, size, scale);
                let needed = if cur.is_empty() {
                    word_w
                } else {
                    cur_w + space_w + word_w
                };
                if !cur.is_empty() && needed > max_width {
                    if max_rows > 0 && lines.len() + 1 >= max_rows {
                        // Last allowed row: append remaining text and truncate with ellipsis.
                        let mut rest = cur;
                        rest.push(' ');
                        rest.push_str(word);
                        let (tr, _) = self.truncate(&rest, size, scale, max_width);
                        lines.push(tr);
                        return (lines, true);
                    }
                    lines.push(cur);
                    cur = String::new();
                    cur_w = 0.0;
                }
                if word_w > max_width && cur.is_empty() {
                    // Single word wider than max_width: break by characters.
                    for ch in word.chars() {
                        let cw = self.char_advance(ch, size, scale);
                        if !cur.is_empty() && cur_w + cw > max_width {
                            if max_rows > 0 && lines.len() + 1 >= max_rows {
                                cur.push(ch);
                                let (tr, _) = self.truncate(&cur, size, scale, max_width);
                                lines.push(tr);
                                return (lines, true);
                            }
                            lines.push(cur);
                            cur = String::new();
                            cur_w = 0.0;
                        }
                        cur.push(ch);
                        cur_w += cw;
                    }
                } else {
                    if !cur.is_empty() {
                        cur.push(' ');
                        cur_w += space_w;
                    }
                    cur.push_str(word);
                    cur_w += word_w;
                }
            }
            if max_rows > 0 && lines.len() >= max_rows {
                elided = true;
                break;
            }
            lines.push(cur);
        }

        (lines, elided)
    }
}

#[derive(Clone, Copy)]
struct ClipPx {
    x0: i32,
    y0: i32,
    x1: i32,
    y1: i32,
}

pub struct Canvas {
    pub width: u32,
    pub height: u32,
    pub scale: f32,
    pub pixels: Vec<u32>,
    clips: Vec<ClipPx>,
}

impl Canvas {
    pub fn new(width: u32, height: u32, scale: f32) -> Self {
        let len = (width as usize).saturating_mul(height as usize);
        Self {
            width,
            height,
            scale: scale.max(0.5),
            pixels: vec![0; len],
            clips: Vec::new(),
        }
    }

    pub fn resize(&mut self, width: u32, height: u32, scale: f32) {
        self.width = width;
        self.height = height;
        self.scale = scale.max(0.5);
        let len = (width as usize).saturating_mul(height as usize);
        if self.pixels.len() != len {
            self.pixels.resize(len, 0);
        }
        self.clips.clear();
    }

    pub fn logical_width(&self) -> f32 {
        self.width as f32 / self.scale
    }

    pub fn logical_height(&self) -> f32 {
        self.height as f32 / self.scale
    }

    pub fn clear(&mut self, color: Color) {
        self.pixels.fill(color.to_u32());
        self.clips.clear();
    }

    fn current_clip(&self) -> ClipPx {
        self.clips.last().copied().unwrap_or(ClipPx {
            x0: 0,
            y0: 0,
            x1: self.width as i32,
            y1: self.height as i32,
        })
    }

    pub fn push_clip(&mut self, rect: Rect) {
        let cur = self.current_clip();
        let x0 = (rect.x * self.scale).floor() as i32;
        let y0 = (rect.y * self.scale).floor() as i32;
        let x1 = (rect.right() * self.scale).ceil() as i32;
        let y1 = (rect.bottom() * self.scale).ceil() as i32;
        self.clips.push(ClipPx {
            x0: cur.x0.max(x0),
            y0: cur.y0.max(y0),
            x1: cur.x1.min(x1),
            y1: cur.y1.min(y1),
        });
    }

    pub fn pop_clip(&mut self) {
        self.clips.pop();
    }

    #[inline]
    fn blend_pixel(&mut self, x: i32, y: i32, color: Color, alpha: u8) {
        let clip = self.current_clip();
        if x < clip.x0 || x >= clip.x1 || y < clip.y0 || y >= clip.y1 || alpha == 0 {
            return;
        }
        let idx = (y as usize) * (self.width as usize) + (x as usize);
        if alpha == 255 {
            self.pixels[idx] = color.to_u32();
            return;
        }
        let dst = self.pixels[idx];
        let dr = (dst >> 16) & 0xFF;
        let dg = (dst >> 8) & 0xFF;
        let db = dst & 0xFF;
        let a = alpha as u32;
        let inv = 255 - a;
        let r = (color.r as u32 * a + dr * inv + 127) / 255;
        let g = (color.g as u32 * a + dg * inv + 127) / 255;
        let b = (color.b as u32 * a + db * inv + 127) / 255;
        self.pixels[idx] = (r << 16) | (g << 8) | b;
    }

    fn fill_px(&mut self, x0: i32, y0: i32, x1: i32, y1: i32, color: Color) {
        if color.a == 0 {
            return;
        }
        let clip = self.current_clip();
        let x0 = x0.max(clip.x0);
        let y0 = y0.max(clip.y0);
        let x1 = x1.min(clip.x1);
        let y1 = y1.min(clip.y1);
        if x0 >= x1 || y0 >= y1 {
            return;
        }
        let stride = self.width as usize;
        if color.a == 255 {
            let px = color.to_u32();
            for y in y0..y1 {
                let row = (y as usize) * stride;
                self.pixels[row + x0 as usize..row + x1 as usize].fill(px);
            }
        } else {
            let a = color.a as u32;
            let inv = 255 - a;
            let sr = color.r as u32 * a;
            let sg = color.g as u32 * a;
            let sb = color.b as u32 * a;
            for y in y0..y1 {
                let row = (y as usize) * stride;
                for x in x0..x1 {
                    let dst = self.pixels[row + x as usize];
                    let dr = (dst >> 16) & 0xFF;
                    let dg = (dst >> 8) & 0xFF;
                    let db = dst & 0xFF;
                    let r = (sr + dr * inv + 127) / 255;
                    let g = (sg + dg * inv + 127) / 255;
                    let b = (sb + db * inv + 127) / 255;
                    self.pixels[row + x as usize] = (r << 16) | (g << 8) | b;
                }
            }
        }
    }

    pub fn fill_rect(&mut self, rect: Rect, color: Color) {
        let x0 = (rect.x * self.scale).round() as i32;
        let y0 = (rect.y * self.scale).round() as i32;
        let x1 = (rect.right() * self.scale).round() as i32;
        let y1 = (rect.bottom() * self.scale).round() as i32;
        self.fill_px(x0, y0, x1, y1, color);
    }

    pub fn stroke_rect(&mut self, rect: Rect, thickness: f32, color: Color) {
        let t = (thickness * self.scale).round().max(1.0) as i32;
        let x0 = (rect.x * self.scale).round() as i32;
        let y0 = (rect.y * self.scale).round() as i32;
        let x1 = (rect.right() * self.scale).round() as i32;
        let y1 = (rect.bottom() * self.scale).round() as i32;
        if x1 <= x0 || y1 <= y0 {
            return;
        }
        self.fill_px(x0, y0, x1, (y0 + t).min(y1), color);
        self.fill_px(x0, (y1 - t).max(y0), x1, y1, color);
        self.fill_px(x0, y0, (x0 + t).min(x1), y1, color);
        self.fill_px((x1 - t).max(x0), y0, x1, y1, color);
    }

    pub fn dashed_rect(&mut self, rect: Rect, dash: f32, gap: f32, color: Color) {
        let t = self.scale.round().max(1.0) as i32;
        let d = (dash * self.scale).round().max(1.0) as i32;
        let g = (gap * self.scale).round().max(1.0) as i32;
        let step = d + g;
        let x0 = (rect.x * self.scale).round() as i32;
        let y0 = (rect.y * self.scale).round() as i32;
        let x1 = (rect.right() * self.scale).round() as i32;
        let y1 = (rect.bottom() * self.scale).round() as i32;
        let mut x = x0;
        while x < x1 {
            let ex = (x + d).min(x1);
            self.fill_px(x, y0, ex, y0 + t, color);
            self.fill_px(x, y1 - t, ex, y1, color);
            x += step;
        }
        let mut y = y0;
        while y < y1 {
            let ey = (y + d).min(y1);
            self.fill_px(x0, y, x0 + t, ey, color);
            self.fill_px(x1 - t, y, x1, ey, color);
            y += step;
        }
    }

    pub fn hline(&mut self, x0: f32, x1: f32, y: f32, thickness: f32, color: Color) {
        let t = (thickness * self.scale).round().max(1.0) as i32;
        let px0 = (x0 * self.scale).round() as i32;
        let px1 = (x1 * self.scale).round() as i32;
        let py = (y * self.scale).round() as i32;
        self.fill_px(px0, py, px1, py + t, color);
    }

    pub fn vline(&mut self, x: f32, y0: f32, y1: f32, thickness: f32, color: Color) {
        let t = (thickness * self.scale).round().max(1.0) as i32;
        let px = (x * self.scale).round() as i32;
        let py0 = (y0 * self.scale).round() as i32;
        let py1 = (y1 * self.scale).round() as i32;
        self.fill_px(px, py0, px + t, py1, color);
    }

    /// Draws a crisp square-edged trash can centered at `(cx, cy)` logical pixels.
    pub fn trash_icon(&mut self, cx: f32, cy: f32, color: Color) {
        let cx = cx.round();
        let cy = cy.round();
        // Lid bar and handle
        self.hline(cx - 5.0, cx + 6.0, cy - 4.0, 1.0, color);
        self.hline(cx - 2.0, cx + 3.0, cy - 6.0, 1.0, color);
        // Body
        self.stroke_rect(Rect::new(cx - 4.0, cy - 2.0, 9.0, 9.0), 1.0, color);
        // Two inner slats
        self.vline(cx - 1.5, cy, cy + 5.0, 1.0, color);
        self.vline(cx + 2.0, cy, cy + 5.0, 1.0, color);
    }

    /// Draws a simple crisp checkmark inside `rect`.
    pub fn checkmark(&mut self, rect: Rect, color: Color) {
        let s = self.scale;
        let x0 = rect.x + rect.w * 0.22;
        let y0 = rect.y + rect.h * 0.52;
        let xm = rect.x + rect.w * 0.44;
        let ym = rect.y + rect.h * 0.74;
        let x1 = rect.x + rect.w * 0.80;
        let y1 = rect.y + rect.h * 0.26;
        self.draw_segment(x0 * s, y0 * s, xm * s, ym * s, color);
        self.draw_segment(xm * s, ym * s, x1 * s, y1 * s, color);
    }

    fn draw_segment(&mut self, x0: f32, y0: f32, x1: f32, y1: f32, color: Color) {
        let steps = (x1 - x0).abs().max((y1 - y0).abs()).ceil().max(1.0) as i32;
        let thick = self.scale.round().max(1.0) as i32;
        for i in 0..=steps {
            let t = i as f32 / steps as f32;
            let px = (x0 + (x1 - x0) * t).round() as i32;
            let py = (y0 + (y1 - y0) * t).round() as i32;
            self.fill_px(px, py, px + thick, py + thick, color);
        }
    }

    /// Draws single-line text starting at logical `(x, y)` (top-left of line box).
    /// Returns the logical advance width drawn.
    pub fn draw_text(
        &mut self,
        atlas: &mut FontAtlas,
        text: &str,
        x: f32,
        y: f32,
        size: f32,
        color: Color,
    ) -> f32 {
        let scale = self.scale;
        let px = size * scale;
        let (ascent, _) = atlas.line_metrics(px);
        let baseline = y * scale + ascent;
        let mut cursor_x = x * scale;

        for ch in text.chars() {
            let glyph = atlas.glyph(ch, px);
            let m = glyph.metrics;
            if m.width > 0 && m.height > 0 {
                let gx0 = (cursor_x + m.xmin as f32).round() as i32;
                let gy0 = (baseline - m.height as f32 - m.ymin as f32).round() as i32;
                for row in 0..m.height {
                    let row_off = row * m.width;
                    let py = gy0 + row as i32;
                    for col in 0..m.width {
                        let cov = glyph.bitmap[row_off + col];
                        if cov > 0 {
                            let alpha = if color.a == 255 {
                                cov
                            } else {
                                ((cov as u32 * color.a as u32 + 127) / 255) as u8
                            };
                            self.blend_pixel(gx0 + col as i32, py, color, alpha);
                        }
                    }
                }
            }
            cursor_x += m.advance_width;
        }
        (cursor_x / scale) - x
    }

    /// Draws text vertically centered within `rect` (horizontally left-aligned at `x`).
    pub fn draw_text_vcenter(
        &mut self,
        atlas: &mut FontAtlas,
        text: &str,
        x: f32,
        rect: Rect,
        size: f32,
        color: Color,
    ) -> f32 {
        let lh = atlas.line_height(size, self.scale);
        let y = rect.y + (rect.h - lh) * 0.5;
        self.draw_text(atlas, text, x, y, size, color)
    }

    /// Draws text centered both horizontally and vertically inside `rect`.
    pub fn draw_text_centered(
        &mut self,
        atlas: &mut FontAtlas,
        text: &str,
        rect: Rect,
        size: f32,
        color: Color,
    ) {
        let w = atlas.measure_text(text, size, self.scale);
        let lh = atlas.line_height(size, self.scale);
        let x = rect.x + (rect.w - w) * 0.5;
        let y = rect.y + (rect.h - lh) * 0.5;
        self.draw_text(atlas, text, x, y, size, color);
    }

    /// Writes the current framebuffer as `<w> <h>\n<RGBA bytes>` for automated captures.
    #[allow(dead_code)]
    pub fn write_raw_rgba(&self, path: &std::path::Path) -> std::io::Result<()> {
        let mut out = format!("{} {}\n", self.width, self.height).into_bytes();
        out.reserve(self.pixels.len() * 4);
        for &px in &self.pixels {
            out.push(((px >> 16) & 0xFF) as u8);
            out.push(((px >> 8) & 0xFF) as u8);
            out.push((px & 0xFF) as u8);
            out.push(255);
        }
        std::fs::write(path, out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrap_adds_ellipsis_when_spaceless_word_overflows_max_rows() {
        let mut atlas = FontAtlas::new();
        let long = "a".repeat(200);
        let (lines, elided) = atlas.wrap(&long, 11.0, 1.0, 120.0, 2);
        assert!(elided);
        assert_eq!(lines.len(), 2);
        assert!(lines[1].ends_with('…'), "got {:?}", lines[1]);
    }
}
