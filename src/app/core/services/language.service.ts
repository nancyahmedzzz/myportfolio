import { DOCUMENT } from '@angular/common';
import { Injectable, computed, effect, inject, signal } from '@angular/core';
import { I18N } from '../data/i18n';
import { Lang } from '../models/portfolio.models';

const STORAGE_KEY = 'portfolio_lang';
const LANGUAGES: readonly Lang[] = ['ar', 'en', 'de'];
const DEFAULT_LANG: Lang = 'en';

function readStoredLang(): Lang {
  try {
    const stored = localStorage.getItem(STORAGE_KEY) as Lang | null;
    return stored && LANGUAGES.includes(stored) ? stored : DEFAULT_LANG;
  } catch {
    return DEFAULT_LANG;
  }
}

/** Owns the active language: document lang/dir attributes and the string dictionary. */
@Injectable({ providedIn: 'root' })
export class LanguageService {
  private readonly document = inject(DOCUMENT);
  private readonly currentLang = signal<Lang>(readStoredLang());

  readonly lang = this.currentLang.asReadonly();
  readonly isRtl = computed(() => this.currentLang() === 'ar');
  readonly dict = computed(() => I18N[this.currentLang()]);

  constructor() {
    effect(() => this.writeDocumentAttributes(this.currentLang()));
  }

  set(lang: Lang): void {
    this.currentLang.set(lang);
  }

  /** Translated string, or undefined when the key is unknown. */
  translate(key: string): string | undefined {
    return this.dict()[key];
  }

  private writeDocumentAttributes(lang: Lang): void {
    const direction = lang === 'ar' ? 'rtl' : 'ltr';
    this.document.documentElement.setAttribute('lang', lang);
    this.document.documentElement.setAttribute('dir', direction);
    this.document.body.setAttribute('dir', direction);
    try {
      localStorage.setItem(STORAGE_KEY, lang);
    } catch {
      // Private browsing can block storage; the page still works without it.
    }
  }
}
