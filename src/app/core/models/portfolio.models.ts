/** A language the portfolio is translated into. */
export type Lang = 'ar' | 'en' | 'de';

/** Colour theme applied to the document. */
export type Theme = 'dark' | 'light';

/** One project card in the showcase carousel. */
export interface Project {
  readonly title: string;
  readonly desc: string;
  readonly image: string;
  readonly fullDescription: string;
  readonly features: readonly string[];
  readonly tags: readonly string[];
  readonly category: string;
  readonly live?: string;
  readonly github?: string;
  /** Per-language overrides; English falls back to the base fields. */
  readonly i18n?: Partial<Record<Lang, ProjectTranslation>>;
}

/** Translated copy for a project. */
export interface ProjectTranslation {
  readonly category?: string;
  readonly desc?: string;
  readonly fullDescription?: string;
  readonly features?: readonly string[];
  readonly tags?: readonly string[];
}

/** All static content shown on the site. */
export interface Profile {
  readonly email: string;
  readonly projects: readonly Project[];
}

/** UI strings keyed by message id, per language. */
export type Translations = Record<Lang, Readonly<Record<string, string>>>;
