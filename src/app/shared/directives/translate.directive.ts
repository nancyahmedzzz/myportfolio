import { Directive, ElementRef, effect, inject, input } from '@angular/core';
import { LanguageService } from '../../core/services/language.service';

/** Sets the element's text from the translation dictionary and keeps it in sync. */
@Directive({ selector: '[appTranslate]' })
export class TranslateDirective {
  readonly appTranslate = input.required<string>();

  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly language = inject(LanguageService);

  constructor() {
    effect(() => {
      const value = this.language.dict()[this.appTranslate()];
      if (value !== undefined) {
        this.host.nativeElement.textContent = value;
      }
    });
  }
}

/** Sets the element's inner HTML from the dictionary (for strings carrying markup). */
@Directive({ selector: '[appTranslateHtml]' })
export class TranslateHtmlDirective {
  readonly appTranslateHtml = input.required<string>();

  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly language = inject(LanguageService);

  constructor() {
    effect(() => {
      const value = this.language.dict()[this.appTranslateHtml()];
      if (value !== undefined) {
        this.host.nativeElement.innerHTML = value;
      }
    });
  }
}

/** Sets the element's aria-label from the dictionary. */
@Directive({ selector: '[appTranslateAria]' })
export class TranslateAriaDirective {
  readonly appTranslateAria = input.required<string>();

  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly language = inject(LanguageService);

  constructor() {
    effect(() => {
      const value = this.language.dict()[this.appTranslateAria()];
      if (value !== undefined) {
        this.host.nativeElement.setAttribute('aria-label', value);
      }
    });
  }
}

/** Sets the element's title attribute from the dictionary. */
@Directive({ selector: '[appTranslateTitle]' })
export class TranslateTitleDirective {
  readonly appTranslateTitle = input.required<string>();

  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly language = inject(LanguageService);

  constructor() {
    effect(() => {
      const value = this.language.dict()[this.appTranslateTitle()];
      if (value !== undefined) {
        this.host.nativeElement.setAttribute('title', value);
      }
    });
  }
}
