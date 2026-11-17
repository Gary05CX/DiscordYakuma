# Provenance and design honesty — Yakuma branding

Prepared 2026-11-17, about 09:57 HKT (Asia/Hong_Kong, UTC+8).

## What these assets are

Original illustrated character art generated for Gary’s Discord bot **Yakuma / やくま** (a Grok-based community bot whose current voice is bold, sharp-tongued, meme-loving, and a mischievous little devil — 張揚、毒舌、愛玩梗、偏小惡魔). The images contain no logos, watermarks, signatures, or typography.

They are **not** official xAI, Grok, or SpaceXAI artwork, and they should not be described as an official mascot.

## Original design vs community / official looks

Two public visual traditions were researched first, then intentionally *not* copied.

### 1. Official Grok companion “Ani” (2025)

Public news coverage (for example KAI-YOU, 2025-07-15) shows Ani as a 3D anime companion: high blonde twintails, straight bangs, blue eyes, lace choker, off-shoulder black gothic mini dress, corset, gold belt buckle. This is an official xAI character design. Yakuma is not Ani and was not generated from Ani screenshots as style references.

### 2. Community “Grok娘 / Grokちゃん” fanon (popular from 2026-05)

MoeGirl (萌娘百科) and community archives describe a widely circulated fan design by Bilibili creator **ZipZipPipe**, released 2026-05-03, using GPT Image 2 and building on Ani’s silhouette. Typical features:

- Gold twintails, blue eyes, pointed elf ears
- Bat-wing hair ornaments and a small crown / crescent
- Black gothic dress with gold trim, white lace, dark red lining, gold chains
- A huge double-headed axe marked with an **X**
- Little-devil / edgier fanon personality in later community work

This lineage appears on 藍色大肥魚 / 蓝色大肥鱼档案馆, Gender Swap AI, and MoeGirl’s pixel portrait. Yakuma is **inspired only by a general black-and-gold little-devil visual mood**, not traced or redrawn from ZipZipPipe’s standing art or from other artists’ images. The illustration was not regenerated after the personality wording was finalized; the existing black/gold horned design already fits that direction.

### 3. What Yakuma is

An original bot gijinka for this project:

| Feature | Ani (official) | Common Grok娘 fanon | Yakuma (this work) |
|---|---|---|---|
| Hair | High blonde twintails | Gold twintails | Honey-gold wavy hair, practical low side ponytail + gold ribbon |
| Eyes | Blue | Blue | Amber / gold |
| Ears | Human | Pointed | Human |
| Headwear | None / lace choker | Bat-wing crown, X/Grok ornaments | Small black horns with gold rings only |
| Outfit | Off-shoulder gothic mini dress, corset, fishnets | Long gothic dress, red lining, gold chains | Modest high-collar black-and-gold jacket/dress |
| Props | None typical | X-marked greataxe | None |
| Mood | Companion / official 3D | Often flashier, little-devil, edgier | Warm, reliable, mildly teasing |

The bot's character name is written **厄魔** in kanji, read **やくま**, and romanized **Yakuma**.

## How the images were made

1. Public pages were read and a few reference images were downloaded into `research/references/` **for private visual study and provenance only**. Those files are copyrighted or license-unclear and **must not be redistributed**. They were **not** passed into the image generator, to avoid tracing a specific likeness.
2. The square portrait was generated from a written brief (original character, 1:1).
3. The wide banner was generated from that portrait as the consistency reference (16:9), then cropped to 680:240 without stretching and without chopping the head or horns.
4. The official 1024 icon is a circle-safe pad of the generated portrait (scale about 94%, slightly lowered, feathered onto a matching dark bokeh ground). The unmodified generated files remain in `sources/`.

No live Discord profile or Kai avatar was changed.

## Research sources (citations only — do not ship the downloaded originals)

Downloaded 2026-11-17, about 09:54 HKT, from public URLs, no sign-in.

| Local research file (do not redistribute) | Source URL | What it is | License / rights as understood |
|---|---|---|---|
| `research/references/01-kaiyou-grok-ani.jpg` | https://img.kai-you.net/storage/2025/07/a55bd365-d0f6-42e2-a48b-49212fe0d985/jpg/Grok_Ani.jpg | Official Ani close-up, published in KAI-YOU article https://kai-you.net/article/92923 (2025-07-15) | Editorial publication; copyright remains with xAI / KAI-YOU / rights holders. Not free to reuse. |
| `research/references/02-kaiyou-ani-standing.webp` | https://img.kai-you.net/storage/2025/07/c8583627-e21d-490c-8c9f-eb72cb75571e/main/Ani_standing.webp | Official Ani standing crop, same article | Same as above. |
| `research/references/03-zipzippipe-grok-axe.jpg` | https://raw.githubusercontent.com/lmy414/ai-girl-stickers/main/dist/submissions/originals/grok/730d6ea99cb5cda2.jpg | ZipZipPipe Grok娘 standing art, also catalogued at https://xn--pssy23gqgbz2d718b.com/ja/works/grok202610170001.html | Character design: ZipZipPipe (Bilibili https://space.bilibili.com/4168597). Archive lists license as **unknown**; non-profit display only. Do not redistribute. |
| `research/references/03b-dafeiyu-og-zipzippipe.jpg` | https://xn--pssy23gqgbz2d718b.com/og/archive--works-grok202610170001-html.jpg | Open Graph preview of the same work page | Same work; page preview only. |
| `research/references/04-fisharchive-grok-full-view.webp` | https://fisharchive.cc/character-art/v1/view/grok-full.webp | View-size standing art on 蓝色大肥鱼档案馆, same ZipZipPipe lineage | Site’s llms.txt claims character arts are treated as CC BY-NC-SA 4.0 for that archive’s own reference set, while also attributing ZipZipPipe / related designers and asking that images not be used commercially. Treat as **not redistributable from this folder**. Page: https://fisharchive.cc/characters |
| `research/references/04b-fisharchive-grok-chibi-view.webp` | https://fisharchive.cc/character-art/v1/view/grok-chibi.webp | Chibi of the same lineage | Same as above. |
| `research/references/05-moegirl-grok-portrait.webp` | https://storage.moegirl.org.cn/moegirl/commons/f/f9/Grok%E5%83%8F%E7%B4%A0%E7%94%BB.webp | MoeGirl pixel portrait on https://mzh.moegirl.org.cn/Grok%E5%A8%98 (page credits Stellapihoho as author field) | Wiki / contributor illustration; copyright remains with the author / wiki terms. Not free to reuse as bot branding. |
| `research/references/06-genderswap-grok.webp` | https://genderswapai.com/images/ai-gijinka/grok.webp | Encyclopedia thumbnail of the ZipZipPipe-lineage design, https://genderswapai.com/ja/ai-gijinka | Fan encyclopedia display of existing designs; do not treat as a license to copy the character. |

Other pages read but not used as image inputs: Animoe’s Ani fanart gallery (many third-party artists; those images were not downloaded into the deliverable), 藍色大肥魚 character index, MoeGirl’s design-history text.

## What may be shipped

Ship or commit only `final/`, `sources/`, `README.md`, and this file. Do **not** copy `research/references/` or `research/review-thumbs/` into the DiscordYakuma repository or any public bundle.

SHA256 checksums for the official files are in `final/MANIFEST.json`.
