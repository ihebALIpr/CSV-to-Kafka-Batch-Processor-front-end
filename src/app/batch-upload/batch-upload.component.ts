
import { Component, OnInit, OnDestroy, signal, computed, effect, inject } from '@angular/core';
import { CommonModule } from '@angular/common';
import { HttpClient, HttpEventType, HttpClientModule } from '@angular/common/http';
import { toSignal, toObservable } from '@angular/core/rxjs-interop';
import { catchError, map, of, Subject, takeUntil } from 'rxjs';
import { WebSocketSubject, webSocket } from 'rxjs/webSocket';

interface ProcessedMessage {
  id: string;
  name: string;
  description: string;
  phoneNumber: string;
  country: string;

  timestamp: Date;
}

interface StatusMessage {
  status: 'UPLOADING' | 'UPLOADED' | 'PROCESSING' | 'COMPLETED' | 'ERROR';
  message: string;
  jobId?: number;
  timestamp?: Date;
}

interface UploadResponse {
  success: boolean;
  message: string;
  jobId?: number;
  filename?: string;
}

@Component({
  selector: 'app-batch-upload',
  standalone: true,
  imports: [CommonModule, HttpClientModule],
  templateUrl: './batch-upload.component.html',
  styleUrls: ['./batch-upload.component.scss']
})
export class BatchUploadComponent implements OnInit, OnDestroy {
  private http = inject(HttpClient);

  private readonly apiUrl = 'http://localhost:9090/api/batch';
  private readonly wsUrl = 'http://localhost:9090/ws-endpoint';
  selectedFile = signal<File | null>(null);
  uploadProgress = signal<number>(0);
  isUploading = signal<boolean>(false);
  processedMessages = signal<ProcessedMessage[]>([]);
  statusMessages = signal<StatusMessage[]>([]);
  connected = signal<boolean>(false);

  selectedFileName = computed(() =>
    this.selectedFile()?.name ?? 'Choose CSV File'
  );

  messageCount = computed(() =>
    this.processedMessages().length
  );

  hasMessages = computed(() =>
    this.processedMessages().length > 0
  );

  hasStatus = computed(() =>
    this.statusMessages().length > 0
  );

  uploadButtonText = computed(() =>
    this.isUploading() ? 'Processing...' : 'Upload & Process'
  );

  uploadButtonDisabled = computed(() =>
    !this.selectedFile() || this.isUploading()
  );

  connectionStatusText = computed(() =>
    this.connected() ? '● Connected' : '○ Disconnected'
  );

  connectionStatusClass = computed(() =>
    this.connected() ? 'connected' : 'disconnected'
  );

 
  successCount = computed(() =>
    this.statusMessages().filter(s => s.status === 'COMPLETED').length
  );

  errorCount = computed(() =>
    this.statusMessages().filter(s => s.status === 'ERROR').length
  );

  private stompClient: WebSocketSubject<any> | null = null;
  private destroy$ = new Subject<void>();

  constructor() {
    effect(() => {
      console.log(`Connection status changed: ${this.connected()}`);
    });

    effect(() => {
      console.log(`Messages processed: ${this.messageCount()}`);
    });
  }

  ngOnInit(): void {
    this.connectWebSocket();
  }

  ngOnDestroy(): void {
    this.disconnectWebSocket();
    this.destroy$.next();
    this.destroy$.complete();
  }

  connectWebSocket(): void {
    try {
      this.stompClient = webSocket({
        url: 'ws://localhost:9090/ws-endpoint',
        deserializer: (msg) => msg.data,
        openObserver: {
          next: () => {
            console.log('WebSocket Connected');
            this.connected.set(true);

            this.subscribeToTopics();
          }
        },
        closeObserver: {
          next: () => {
            console.log('WebSocket Disconnected');
            this.connected.set(false);

            // Retry connection after 5 seconds
            setTimeout(() => this.connectWebSocket(), 5000);
          }
        }
      });

      // Subscribe to incoming messages
      this.stompClient.pipe(
        takeUntil(this.destroy$)
      ).subscribe({
        next: (message) => {
          try {
            const data = JSON.parse(message);
            this.handleWebSocketMessage(data);
          } catch (e) {
            console.error('Error parsing WebSocket message:', e);
          }
        },
        error: (error) => {
          console.error('WebSocket error:', error);
          this.connected.set(false);
          setTimeout(() => this.connectWebSocket(), 5000);
        }
      });

    } catch (error) {
      console.error('WebSocket connection error:', error);
      this.connected.set(false);
      setTimeout(() => this.connectWebSocket(), 5000);
    }
  }

  subscribeToTopics(): void {
    // Send subscription requests
    if (this.stompClient) {
      this.stompClient.next({
        type: 'SUBSCRIBE',
        topic: 'messages'
      });

      this.stompClient.next({
        type: 'SUBSCRIBE',
        topic: 'status'
      });
    }
  }

  handleWebSocketMessage(data: any): void {
console.log({xxxxxxxxxxx: data.topic})
    if (data.topic === 'message') {
      // Handle processed messages from Kafka
      console.log({ message: data })
      this.processedMessages.update(messages => {
        const newMessages = [{
          ...data.payload,
          timestamp: new Date()
        }, ...messages];

        return newMessages.slice(0, 100);
      });
    } else if (data.topic === 'status') {
      // Handle status updates
      console.log(this.statusMessages)
      this.statusMessages.update(statuses => {
        const newStatuses = [{
          ...data.payload,
          timestamp: new Date()
        }, ...statuses];

        return newStatuses.slice(0, 50);
      });
    }
  }

  disconnectWebSocket(): void {
    if (this.stompClient) {
      this.stompClient.complete();
      this.stompClient = null;
      this.connected.set(false);
    }
  }

  onFileSelected(event: Event): void {
    const input = event.target as HTMLInputElement;
    const file = input.files?.[0];

    if (file) {
      if (file.type === 'text/csv' || file.name.endsWith('.csv')) {
        this.selectedFile.set(file);
      } else {
        alert('Please select a CSV file');
        input.value = '';
        this.selectedFile.set(null);
      }
    }
  }

  uploadFile(): void {
    const file = this.selectedFile();

    if (!file) {
      alert('Please select a file first');
      return;
    }

    const formData = new FormData();
    formData.append('file', file);

    this.isUploading.set(true);
    this.uploadProgress.set(0);

    this.http.post<UploadResponse>(`${this.apiUrl}/upload`, formData, {
      reportProgress: true,
      observe: 'events'
    }).pipe(
      takeUntil(this.destroy$),
      map(event => {
        if (event.type === HttpEventType.UploadProgress && event.total) {
          const progress = Math.round((100 * event.loaded) / event.total);
          this.uploadProgress.set(progress);
        } else if (event.type === HttpEventType.Response) {
          return event.body;
        }
        return null;
      }),
      catchError(error => {
        console.error('Upload error:', error);
        alert('Upload failed: ' + (error.error?.message || error.message));
        return of(null);
      })
    ).subscribe({
      next: (response) => {
        if (response) {
          console.log('Upload response:', response);
          this.isUploading.set(false);
          this.uploadProgress.set(100);
        }
      },
      error: (error) => {
        this.isUploading.set(false);
        console.error('Subscription error:', error);
      }
    });
  }

  clearMessages(): void {
    this.processedMessages.set([]);
  }

  clearStatus(): void {
    this.statusMessages.set([]);
  }

  getStatusClass(status: string): string {
    const statusMap: Record<string, string> = {
      'UPLOADING': 'status-info',
      'UPLOADED': 'status-success',
      'PROCESSING': 'status-warning',
      'COMPLETED': 'status-success',
      'ERROR': 'status-error'
    };
    return statusMap[status] || 'status-default';
  }

  trackByMessageId(index: number, message: ProcessedMessage): string {
    console.log("xxxx")
    return `${message.id}`;
  }

  trackByStatusIndex(index: number, status: StatusMessage): number {
    return index;
  }
}