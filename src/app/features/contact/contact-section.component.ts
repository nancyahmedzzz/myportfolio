import { ChangeDetectionStrategy, Component, OnDestroy, computed, inject, signal } from '@angular/core';
import { PROFILE } from '../../core/data/profile';
import { LanguageService } from '../../core/services/language.service';
import { ToastService } from '../../core/services/toast.service';
import { GlowCardDirective } from '../../shared/directives/glow-card.directive';
import { TranslateDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

const COPY_FEEDBACK_MS = 2200;

/** Contact section, including the copy-email action. */
@Component({
  selector: 'app-contact-section',
  imports: [GlowCardDirective, TranslateDirective, TranslateHtmlDirective],
  templateUrl: './contact-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ContactSectionComponent implements OnDestroy {
  private readonly language = inject(LanguageService);
  private readonly toast = inject(ToastService);

  protected readonly email = PROFILE.email;
  private readonly copyState = signal<string | null>(null);
  private resetTimer?: ReturnType<typeof setTimeout>;

  protected readonly copyLabel = computed(
    () => this.copyState() ?? this.language.translate('connect_copy_val') ?? 'Click to copy',
  );

  ngOnDestroy(): void {
    clearTimeout(this.resetTimer);
  }

  protected async copyEmail(): Promise<void> {
    const lang = this.language.lang();
    try {
      await navigator.clipboard.writeText(this.email);
      this.copyState.set(lang === 'ar' ? 'تم النسخ!' : lang === 'de' ? 'Kopiert!' : 'Copied!');
      this.toast.show(this.language.translate('toast_email_copied') ?? 'Email copied to clipboard!');
      clearTimeout(this.resetTimer);
      this.resetTimer = setTimeout(() => this.copyState.set(null), COPY_FEEDBACK_MS);
    } catch {
      const failed =
        lang === 'ar'
          ? 'تعذر نسخ البريد.'
          : lang === 'de'
            ? 'Kopieren fehlgeschlagen.'
            : 'Failed to copy email.';
      this.toast.show(failed);
    }
  }
}
