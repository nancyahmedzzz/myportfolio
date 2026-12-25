import { ChangeDetectionStrategy, Component } from '@angular/core';
import { GlowCardDirective } from '../../shared/directives/glow-card.directive';
import { TranslateDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

@Component({
  selector: 'app-services-section',
  imports: [GlowCardDirective, TranslateDirective, TranslateHtmlDirective],
  templateUrl: './services-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ServicesSectionComponent {}
