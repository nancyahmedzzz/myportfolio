# Nancy Ahmed — Portfolio

My personal portfolio site, built as an Angular single-page app.

## Stack

- **Angular 22** — standalone components, signals, zoneless change detection
- **Plain CSS** — one global stylesheet (`src/styles.css`); no UI framework
- No router: the page is a single document with anchor navigation (`#about`, `#work`, …)

## Commands

```bash
npm install      # install dependencies
npm start        # dev server on http://localhost:4200
npm run build    # production build into docs/
```

## Project structure

```
src/
├── index.html                 document shell (fonts, icons, favicons)
├── main.ts                    bootstrap
├── styles.css                 global stylesheet for the whole site
└── app/
    ├── app.ts / app.html      page composition
    ├── core/
    │   ├── models/            Project, Profile, Lang, Theme types
    │   ├── data/profile.ts    contact details and project list
    │   ├── data/i18n.ts       UI strings (Arabic, English, German)
    │   └── services/          language, theme, toast, project modal, reveal
    ├── shared/directives/
    │   ├── translate.directive.ts   [appTranslate], [appTranslateHtml], [appTranslateAria], [appTranslateTitle]
    │   └── lanyard.directive.ts     pendulum physics for the ID badge
    └── features/
        ├── background/        space background
        ├── astrolabe/         spinning corner decoration
        ├── top-controls/      language menu + theme switch
        ├── navigation/        pill navbar with scroll spy
        ├── hero/              hero section
        ├── about/             about section (badge is a directive)
        ├── marquee/           technology marquee
        ├── experience/        experience cards
        ├── projects/          carousel + project modal
        ├── services/          services grid
        ├── contact/           contact section and copy-email action
        ├── footer/            footer
        └── ui/                toast, scroll-to-top
public/
└── data/                      images, favicons and CV.pdf (copied to the build as-is)
docs/                          production build published by GitHub Pages
```

## Content

- **Projects**: `src/app/core/data/profile.ts`
- **Translations**: `src/app/core/data/i18n.ts` — every `[appTranslate]` key must exist in all three languages
- **CV**: replace `public/data/CV.pdf`, then `npm run build`

## Deployment

GitHub Pages publishes the `docs/` folder of this repository. `npm run build` writes the production
bundle there with a relative base href (`./`), so it works at `/myportfolio/` or at a custom domain
without a rebuild.

The old static site (`index.html`, `app.js`, `data.js`, `languages.js`, `styles.css`, `data/` at the
repository root) is kept in place so the live site keeps working until Pages is switched to `docs/`.
Once it is switched, those files can be deleted.
