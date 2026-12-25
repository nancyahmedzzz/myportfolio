import { ChangeDetectionStrategy, Component } from '@angular/core';
import { TranslateDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

@Component({
  selector: 'app-site-footer',
  imports: [TranslateDirective, TranslateHtmlDirective],
  templateUrl: './site-footer.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class SiteFooterComponent {}
