import { Component } from '@angular/core';
 import { BatchUploadComponent } from './batch-upload/batch-upload.component';

@Component({
  selector: 'app-root',
  imports: [ BatchUploadComponent],
  standalone:true,
  template: '<app-batch-upload></app-batch-upload>',
  
})
export class AppComponent {
  title = 'my-angular-app';
}
