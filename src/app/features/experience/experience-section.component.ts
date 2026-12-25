import { ChangeDetectionStrategy, Component } from '@angular/core';
import { TranslateDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

@Component({
  selector: 'app-experience-section',
  imports: [TranslateDirective, TranslateHtmlDirective],
  templateUrl: './experience-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ExperienceSectionComponent {}
