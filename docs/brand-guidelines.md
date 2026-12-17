# Open Runs visual identity

![Open Runs](assets/banner.svg)

The two open lanes form the **O** in Open Runs. The play symbol points toward the next workflow run. The banner extends those lanes into a series of checkpoints.

## Choose an asset

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/wordmark-dark.svg">
  <img src="assets/wordmark.svg" width="360" alt="Open Runs wordmark">
</picture>

| Use | File |
| --- | --- |
| Icon on a light surface | [Teal and ink SVG](assets/logo.svg) |
| Icon on a dark surface | [Mint and lime SVG](assets/logo-dark.svg) |
| One-color icon on a dark surface | [White SVG](assets/logo-light.svg) |
| Square avatar with a white background | [512 × 512 PNG](assets/logo.png) |
| Icon and name together | [Light background](assets/wordmark.svg) or [dark background](assets/wordmark-dark.svg) |
| Shared header for every README | [1280 × 304 SVG](assets/banner.svg) |
| Repository social preview | [1280 × 640 PNG](assets/social-preview.png) · [Editable SVG](assets/social-preview.svg) |

Use the icon alone below 150 px of available width. Keep it at least 24 px wide and leave a quarter of its width clear on each side. Scale the artwork proportionally. Keep the two lanes, the gap and the triangle together.

## Color and typography

| Color | Hex | Use |
| --- | --- | --- |
| Ink | `#0B1525` | Dark backgrounds and text on white |
| Snow | `#F5FAFF` | Text on ink |
| Teal | `#007867` | Icon on light backgrounds |
| Mint | `#35E4C0` | Lanes and icons on ink |
| Lime | `#D1FA59` | Play symbol, highlighted lane and license badge |

Write **Open Runs** as two words in every language. The wordmark uses custom vector lettering. Use the supplied SVG to reproduce it. For supporting text, use the platform’s default sans-serif font. Keep descriptions short and specific, such as “GitHub Actions analytics.”

## README and social preview

Keep the language selector first and the localized description below the badges. The [technology and license badges](assets/badges/) are local SVGs. The live badge reports the [collector build and offline tests](../.github/workflows/collector.yml) on `main`. It covers only the collector.

Use the PNG below for the repository social preview. After editing the SVG, export it at 1280 × 640 with the ink background intact. Updating the file in Git alone does not update the repository's social preview setting.

![Open Runs social preview with the GitHub Actions analytics tagline](assets/social-preview.png)
