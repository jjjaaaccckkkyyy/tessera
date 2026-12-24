# Design tokens

Canonical specification for Tessera's web UI design system (`web/`). Future frontend changes must reuse these tokens, preserve the bright pastel Pixar aesthetic, and update this file in the same diff whenever tokens change.

## Source of truth and non-negotiables

- **Daylight-only palette.** `:root` declares `color-scheme: light`. Do not add dark interfaces, `[data-theme="dark"]` selectors, theme toggles, or dark-mode storage helpers. Keep code blocks on warm paper (`--bg-code: #F8F3EE`), never dark terminal slabs.
- **Warm, sunlit Pixar feel.** Build depth from warm cream surfaces, brown-tinted shadows (`rgba(74, 52, 34, ...)`), soft top-edge white specular highlights, rounded squircles and capsules, and balanced pastel accents. Avoid neon gradients, harsh black/slate borders, and decorative AI-slop chrome.
- **Files that own tokens.**
  - [web/src/index.css](../web/src/index.css) owns CSS custom properties, Tailwind v4 `@theme inline` bindings, shadows, motion utilities, focus rings, and `.md-body` prose rules.
  - [web/index.html](../web/index.html) loads web fonts from Google Fonts and defines the 4-tile SVG favicon.
  - [web/src/utils/format.ts](../web/src/utils/format.ts) exports `BOT_COLOR_SWATCHES` and `PASTEL_TONES`.
  - [web/src/components/BrandMark.tsx](../web/src/components/BrandMark.tsx) and [web/src/components/BotAvatar.tsx](../web/src/components/BotAvatar.tsx) own the brand mark and squircle avatar rendering rules.

## Color tokens

### Neutral surfaces and borders

| CSS variable | Tailwind `@theme inline` | Value | Usage |
| --- | --- | --- | --- |
| `--bg-canvas` | `--color-canvas` | `#FFFDF9` | Main chat canvas, root background, auth backdrop base, form input fill |
| `--bg-surface` | `--color-surface` | `#FAF3EB` | Sidebar, Activity drawer, secondary pill buttons, collapsed disclosure rows, blockquote background, inline code fill |
| `--bg-elevated` | `--color-elevated` | `#FFFFFF` | AI message bubbles, auth card, modals, command palette, composer shell, cards inside `--bg-surface` |
| `--bg-hover` | `--color-hover` | `#F3E8DC` | Hover background for quiet icon/row buttons, disabled send button, skeleton blocks |
| `--bg-active` | — | `#E6F2FF` | Active direct-message row in sidebar, highlighted option in mention picker and command palette |
| `--bg-code` | — | `#F8F3EE` | Fenced code blocks (`CodeBlock`) and expanded tool detail panels |
| `--border-hairline` | `--color-hairline` | `#EAE0D4` | Default section dividers, cards, bubbles, sidebar/drawer edges, inline code borders |
| `--border-strong` | `--color-hairline-strong` | `#D9C9B6` | Form inputs, scrollbar thumb, `<kbd>` chips in command palette, inactive switches |

### Ink hierarchy

Tessera uses warm plum-charcoal inks instead of pure black or cool gray.

| CSS variable | Tailwind `@theme inline` | Value | Usage |
| --- | --- | --- | --- |
| `--text-primary` | `--color-ink` | `#2D2438` | Headings, body copy, active labels, reasoning card prose, inline code text |
| `--text-secondary` | `--color-ink-secondary` | `#524660` | Subtitles, section headers, form labels, quiet action buttons, inactive icons |
| `--text-muted` | `--color-ink-muted` | `#655973` | Timestamps, `@handle` hints, placeholders, empty-state helper text |

### Primary accent

| CSS variable | Tailwind `@theme inline` | Value | Usage |
| --- | --- | --- | --- |
| `--accent` | `--color-accent` | `#2B6CE6` | Primary CTA fallback background, focus outline tint, second streaming dot |
| `--accent-hover` | `--color-accent-hover` | `#2159C6` | Primary CTA hover accent |
| `--accent-soft` | `--color-accent-soft` | `#E8F2FF` | Soft accent surface tint |
| `--accent-border` | — | `#C0DCFF` | Active DM row border, selected AI bubble border, blockquote accent rule, input focus border |
| `--accent-ink` | — | `#FFFFFF` | Foreground icon/text on solid primary and steering submit buttons |
| `--accent-text` | — | `#1B4EA8` | Inline links (`.md-body a`), mention handles, routine `Run` action |
| `--btn-primary-grad` | — | `linear-gradient(180deg, #3B7AE8 0%, #2460CE 100%)` | Vertical sunlit gradient for `.pixar-primary` and active send button |

### Pastel semantic families

Always pair a pastel fill with its matching `-border` and `-ink` token to keep contrast readable (`>= 4.5:1` for normal text).

| Family | Fill | Border | Ink | Vivid | Semantic role |
| --- | --- | --- | --- | --- | --- |
| Sky | `--pastel-sky` (`#E7F2FF`) | `--pastel-sky-border` (`#C0DCFF`) | `--pastel-sky-ink` (`#1B4EA8`) | — | Human message bubbles, `Add skill` button, `Add starter teammates` button, Teammates palette tag, first starter card |
| Coral | `--pastel-coral` (`#FFECE4`) | `--pastel-coral-border` (`#FFCBB8`) | `--pastel-coral-ink` (`#9A331E`) | `--pastel-coral-vivid` (`#F06E5B`) | Active group chat row, group header icon, Group Chats palette tag, first streaming dot |
| Mint | `--pastel-mint` (`#E3F7EE`) | `--pastel-mint-border` (`#B2E7D1`) | `--pastel-mint-ink` (`#146347`) | — | Live task card border, Activity reply status pill (`running` and `delivered`), tool call chips, `Copied` confirmation state |
| Butter | `--pastel-butter` (`#FFF4D2`) | `--pastel-butter-border` (`#F2D47E`) | `--pastel-butter-ink` (`#754B00`) | — | Steering/guiding banner, steering note chips, numbered plan steps, enabled routine icon, Routines palette tag |
| Lavender | `--pastel-lavender` (`#F2EBFF`) | `--pastel-lavender-border` (`#D9C6FF`) | `--pastel-lavender-ink` (`#4A2C9D`) | — | `@mention` chips, `<kbd>` shortcut badges, active Activity button and header icon, reasoning cards, Actions palette tag |
| Rose | `--pastel-rose` (`#FFE8F0`) | `--pastel-rose-border` (`#FFBDD4`) | `--pastel-rose-ink` (`#9A1E43`) | — | Error banners, failed replies, destructive `Delete` buttons, skill-delete hover |

### Status tokens

| CSS variable | Tailwind `@theme inline` | Value | Soft pair | Usage |
| --- | --- | --- | --- | --- |
| `--status-live` | `--color-status-live` | `#1B8760` | `--status-live-soft` (`#E3F7EE`) | Live SSE dot, running avatar dot, enabled routine switch, ok/running tool dots, third streaming dot |
| `--status-warn` | `--color-status-warn` | `#A66100` | `--status-warn-soft` (`#FFF4D2`) | Syncing/joining/reconnecting SSE dot, active steering send button |
| `--status-error` | `--color-status-error` | `#BF224A` | `--status-error-soft` (`#FFE8F0`) | Offline SSE dot, failed tool dot |

### Companion and brand palettes

- **`BOT_COLOR_SWATCHES`** (`web/src/utils/format.ts`): `#F06E5B`, `#3C8CE7`, `#2FB085`, `#E39E25`, `#8B6CE8`, `#E05D8C`, `#2FA4B8`, `#E8823A`. Use these for teammate avatars and color picker marbles.
- **`PASTEL_TONES`** (`web/src/utils/format.ts`): cycles starter skill cards through Sky, Coral, Mint, Butter, and Lavender. Rose stays reserved for errors and destructive actions.
- **`BrandMark`** (`web/src/components/BrandMark.tsx`): 4 rounded tiles (`rx="6"` in `40x40` viewBox) filled with `#F06E5B` (top-left), `#3C8CE7` (top-right), `#F2B83A` (bottom-left), and `#2FB085` (bottom-right). Each tile carries a top white specular highlight pill (`fillOpacity="0.34"` on coral/blue/green, `0.38` on yellow). Sizes: `sm` (`28px`), `md` (`34px`), `lg` (`48px`).

## Typography

| Token | Font stack | Weights loaded | Usage |
| --- | --- | --- | --- |
| `--font-display` | `"Fredoka", "Nunito", ui-rounded, ui-sans-serif, system-ui, sans-serif` | `500`, `600` | Page titles, modal/drawer headings, brand wordmark, empty-state greetings, starter card titles, message sender names, `.md-body` headings (apply via `.font-display`) |
| `--font-sans` | `"Nunito", ui-rounded, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif` | `400`, `500`, `600`, `700`, `800` | Default body copy (`15px`, `line-height: 1.6`), navigation, buttons, labels, form fields |
| `--font-mono` | `"JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace` | `400`, `500` | Code blocks, inline code, handles/models/prompts in forms, OTP input, connection details |

- **External font loading.** `web/index.html` loads Fredoka, Nunito, and JetBrains Mono from Google Fonts (`fonts.googleapis.com`). Offline or strict-CSP environments fall back cleanly to the system `ui-rounded`, `ui-sans-serif`, and `ui-monospace` stacks.
- **Minimum font size.** Keep all readable UI text at `12px` or larger (`text-[12px]`). Only `aria-hidden` avatar initials at `2xs` (`10px`) and `xs` (`11px`) may sit below `12px`.
- **Markdown prose (`.md-body`).** Headings use `--font-display` (`h1`: `1.2rem`, `h2`: `1.08rem`, `h3`: `1rem`, `font-weight: 600`). Unordered and ordered lists explicitly restore `list-style-type: disc` and `list-style-type: decimal` to override Tailwind v4 Preflight. Blockquotes use `--bg-surface` with a `3px` `--accent-border` left rule and `0 10px 10px 0` radius. Links use `--accent-text`, `font-weight: 600`, and `text-underline-offset: 2px`.

## Elevation, lighting, and backdrop

| CSS variable | Value | Usage |
| --- | --- | --- |
| `--backdrop` | `rgba(45, 36, 56, 0.28)` | Soft warm modal, command palette, shortcuts, and mobile drawer scrim |
| `--shadow-card` | `0 2px 8px rgba(74, 52, 34, 0.05), 0 1px 2px rgba(74, 52, 34, 0.04)` | Resting cards, AI bubbles, active nav rows, Activity toggle, search trigger |
| `--shadow-float` | `0 10px 28px rgba(74, 52, 34, 0.09), 0 2px 8px rgba(74, 52, 34, 0.05)` | Auth card, modals, command palette, composer shell, mention popover, `.pixar-card:hover`, selected AI bubble |
| `--shadow-btn-primary` | `0 6px 16px rgba(32, 89, 198, 0.24), inset 0 1.5px 0 rgba(255, 255, 255, 0.4), inset 0 -2px 0 rgba(16, 48, 120, 0.2)` | Primary blue CTA buttons (`.pixar-primary` and active send button) |
| `--shadow-avatar` | `0 3px 8px rgba(45, 36, 56, 0.14), inset 0 2px 3px rgba(255, 255, 255, 0.4), inset 0 -2px 4px rgba(32, 18, 48, 0.18)` | Tactile `BotAvatar` squircles |
| `--shadow-pebble` | `inset 0 2px 3px rgba(255, 255, 255, 0.72), 0 8px 20px rgba(74, 52, 34, 0.08)` | Soft glossy pastel pebble elevation token |

Reusable surface classes in `web/src/index.css`:

- `.pixar-primary` combines `--accent`, `--btn-primary-grad`, `--accent-ink`, and `--shadow-btn-primary`.
- `.pixar-pastel-card` applies `inset 0 1.5px 0 rgba(255, 255, 255, 0.78), 0 8px 18px -8px rgba(74, 52, 34, 0.14)` so pastel starter cards lift like glossy tiles.
- `.auth-backdrop` layers four corner radial gradients (Butter 75%, Sky 80%, Coral 72%, Mint 70%) over `--bg-canvas`.

## Shape language and radii

### Squircle avatars (`BotAvatar`)

`BotAvatar` renders initials on a `rounded-[30%]` squircle with a vertical gradient from the base hex to `shadeHex(baseColor, 0.24)` (`155deg`). Text ink uses `darkInkForHex`: luminance `> 0.36` selects `#2D2438`, otherwise `#FFFFFF`. Optional running state renders a `w-3 h-3` `--status-live` dot at `-right-1 -bottom-1` with a `2px` `--bg-surface` border.

| Size | Dimensions | Initials size | Typical usage |
| --- | --- | --- | --- |
| `2xs` | `24x24px` (`w-6 h-6`) | `10px` | Stacked group avatar cluster in sidebar (`-space-x-2`, `border-2` matching row background) |
| `xs` | `28x28px` (`w-7 h-7`) | `11px` | Group chat header stack, mobile message header avatar |
| `sm` | `32x32px` (`w-8 h-8`) | `12px` | Sidebar teammate row, direct chat header, mention picker |
| `md` | `36x36px` (`w-9 h-9`) | `13px` | Desktop AI message bubble avatar |
| `lg` | `56x56px` (`w-14 h-14`) | `20px` | Empty-state greeting, `BotFormModal` preview |

### Radius ladder

| Class | Size | Usage |
| --- | --- | --- |
| `rounded-[32px]` | `32px` | Auth card |
| `rounded-[28px]` | `28px` | Modals, command palette, shortcuts modal |
| `rounded-[26px]` | `26px` | Composer shell |
| `rounded-[22px]` | `22px` | Message bubbles (with `rounded-tl-[6px]` on AI replies and `rounded-tr-[6px]` on human messages) |
| `rounded-3xl` | `24px` | Empty-state pastel starter cards |
| `rounded-2xl` | `16px` | Sidebar rows, banners, Activity cards, code blocks, mention popover, auth inputs |
| `rounded-xl` | `12px` | Modal inputs, icon buttons, sidebar footer buttons, inline reasoning blocks |
| `rounded-lg` | `8px` | `<kbd>` chips, inline `<code>`, `@mention` chips, row hover action buttons |
| `rounded-full` | `9999px` | Primary/secondary CTAs, status pills, tool/step chips, Copy buttons, send button, switches |

## Layout, spacing, and touch targets

- **Viewport shell.** `.app-shell` fixes height to `100dvh` with `overflow: hidden` and safe-area inset padding (`env(safe-area-inset-top)` / `env(safe-area-inset-bottom)`).
- **Persistent regions.** Top headers are `h-16` (`64px`). Desktop sidebar is `w-64` expanded and `w-16` collapsed. Activity drawer is `w-80` (`max-w-[90vw]` on mobile) and starts closed by default. Message stream and composer center inside `max-w-2xl`.
- **Mobile touch targets.** Use `44px` minimum targets on mobile (`< sm`) for interactive header buttons (`h-11 w-11 sm:h-9 sm:w-auto`), composer submit (`h-11 w-11`), and code-block `Copy` pills (`min-h-[44px] sm:min-h-[28px]`). Keep skill delete buttons at least `h-9 w-9`.
- **Hover-revealed row actions.** Use `.touch-reveal` (fades in on `.group:hover`, `.group:focus-within`, and `:focus`; defaults to `opacity: 0.85` on `@media (hover: none)`). Pair with `group-hover:pr-7 group-focus-within:pr-7` on sidebar label containers so titles stay untruncated when idle.

## Motion and focus states

- **Spring buttons (`.pixar-btn`).** `transition: transform 180ms cubic-bezier(0.34, 1.56, 0.64, 1), background-color 140ms ease, box-shadow 140ms ease, opacity 140ms ease`. Hover lifts `-1px`; active presses to `scale(0.97)`.
- **Lift cards (`.pixar-card`).** `transition: transform 200ms cubic-bezier(0.34, 1.56, 0.64, 1), box-shadow 160ms ease, border-color 160ms ease`. Hover lifts `-2px` and promotes to `--shadow-float`.
- **Streaming dots (`.streaming-dots`).** Three `5px` dots in `--pastel-coral-vivid`, `--accent`, and `--status-live` running `dot-bounce` (`1.1s ease-in-out infinite`, staggered `0s`, `0.16s`, `0.32s`). `.md-body.is-streaming > p:last-of-type { display: inline; }` keeps dots inline with the final streamed paragraph.
- **Reduced motion.** `@media (prefers-reduced-motion: reduce)` collapses animations/transitions to `0.01ms`, removes `.pixar-btn` and `.pixar-card` transforms, and freezes `.streaming-dots` at `opacity: 0.85`.
- **Focus rings.** Global `:focus-visible` uses a `2px` outline tinted `color-mix(in srgb, var(--accent) 65%, transparent)` at `outline-offset: 2px`. Inputs, textareas, and selects replace the outline with `--accent-border` and a `4px` halo (`color-mix(in srgb, var(--accent) 16%, transparent)`).

## Rules for future UI changes

- **Reuse CSS tokens.** Reference `var(--...)` variables or `@theme inline` classes. Reserve raw hex values strictly for `BrandMark`, `BOT_COLOR_SWATCHES`, and token definitions inside `web/src/index.css`.
- **Keep every view bright and high-contrast.** Pair every pastel fill with its matching `-ink` token and verify `>= 4.5:1` contrast (`>= 3.0:1` for large bold text) and `>= 12px` text size on desktop and `390x844` mobile.
- **One primary action per view.** Reserve `.pixar-primary` for the single main CTA (for example, `Continue with email`, `Save changes`, active `Send`). Keep secondary actions on `--bg-surface` or `--bg-elevated`. Isolate destructive actions in `--pastel-rose` on the left edge.
- **Progressive disclosure over clutter.** Keep Activity closed by default, collapse technical IDs (such as `generationId`) inside `Connection details`, collapse `Model & routing` and skill forms inside modals, and collapse per-message plan/tool/reasoning details into a single summary pill.
- **Keep tokens and docs in sync.** When changing or adding a token in `web/src/index.css` or `web/src/utils/format.ts`, update this document in the same diff and run `npm --prefix web run typecheck && npm --prefix web test && npm --prefix web run build`.
