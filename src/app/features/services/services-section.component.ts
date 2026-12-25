import { ChangeDetectionStrategy, Component } from '@angular/core';
import { TranslateDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

@Component({
  selector: 'app-services-section',
  imports: [TranslateDirective, TranslateHtmlDirective],
  templateUrl: './services-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class ServicesSectionComponent {}
