#import <UIKit/UIKit.h>
#import <mach/mach_time.h>
#import <pthread.h>
#import <arpa/inet.h>
#import <netinet/in.h>
#import <sys/socket.h>
#import <unistd.h>
#import <time.h>
#import <stdio.h>
#import <stdlib.h>
#import <string.h>
#include "liblogosdelivery.h"

static pthread_mutex_t g_log_mtx = PTHREAD_MUTEX_INITIALIZER;
static FILE *g_log_fp = NULL;
static pthread_mutex_t g_ctx_mtx = PTHREAD_MUTEX_INITIALIZER;
static LogosDeliveryCtx *g_ctx = NULL;
static mach_timebase_info_data_t g_tb = {0, 0};

// When set, didEnterBackground automatically runs beginBackgroundTask + pause(bgPauseDelayMs)
// and calls endBackgroundTask in the reply callback (following library/README.md verbatim!).
static volatile int g_auto_bg_pause = 0;
static volatile uint32_t g_auto_bg_pause_ms = 0;
static volatile int g_auto_fg_resume = 0;

static int64_t wall_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)ts.tv_nsec / 1000000LL;
}

static int64_t mach_ticks_to_ms(uint64_t ticks) {
    if (g_tb.denom == 0) mach_timebase_info(&g_tb);
    __uint128_t ns = ((__uint128_t)ticks * g_tb.numer) / g_tb.denom;
    return (int64_t)(ns / 1000000ULL);
}

static void write_escaped(FILE *fp, const char *s, size_t len) {
    fputc('"', fp);
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        switch (c) {
            case '"':  fputs("\\\"", fp); break;
            case '\\': fputs("\\\\", fp); break;
            case '\n': fputs("\\n", fp);  break;
            case '\r': fputs("\\r", fp);  break;
            case '\t': fputs("\\t", fp);  break;
            default:
                if (c < 0x20) fprintf(fp, "\\u%04x", c);
                else fputc(c, fp);
        }
    }
    fputc('"', fp);
}

static void log_record(const char *kind, const char *name, int ret,
                       const char *payload, size_t payload_len) {
    int64_t wall = wall_ms();
    int64_t abs_ms = mach_ticks_to_ms(mach_absolute_time());
    int64_t cont_ms = mach_ticks_to_ms(mach_continuous_time());

    pthread_mutex_lock(&g_log_mtx);
    if (g_log_fp != NULL) {
        fprintf(g_log_fp,
                "{\"wall_ms\":%lld,\"mono_ms\":%lld,\"boot_ms\":%lld,\"drift_ms\":%lld,\"kind\":",
                (long long)wall, (long long)abs_ms, (long long)cont_ms,
                (long long)(cont_ms - abs_ms));
        write_escaped(g_log_fp, kind, strlen(kind));
        fputs(",\"name\":", g_log_fp);
        write_escaped(g_log_fp, name, strlen(name));
        fprintf(g_log_fp, ",\"ret\":%d,\"payload\":", ret);
        if (payload != NULL) write_escaped(g_log_fp, payload, payload_len);
        else fputs("\"\"", g_log_fp);
        fputs("}\n", g_log_fp);
        fflush(g_log_fp);
    }
    pthread_mutex_unlock(&g_log_mtx);
    NSLog(@"[LOGOS_IOS_TEST] kind=%s name=%s ret=%d wall=%lld abs=%lld cont=%lld payload=%.*s",
          kind, name, ret, (long long)wall, (long long)abs_ms, (long long)cont_ms,
          (int)(payload_len > 300 ? 300 : payload_len), payload ? payload : "");
}

typedef struct {
    pthread_mutex_t mtx;
    pthread_cond_t cond;
    int done;
    int ret;
    char *text;
    LogosDeliveryCtx *created_ctx;
    const char *op_name;
} WaitBox;

static void wb_init(WaitBox *w, const char *op) {
    pthread_mutex_init(&w->mtx, NULL);
    pthread_cond_init(&w->cond, NULL);
    w->done = 0; w->ret = -1; w->text = NULL; w->created_ctx = NULL; w->op_name = op;
}
static void wb_finish(WaitBox *w, int ret, const char *txt, LogosDeliveryCtx *ctx) {
    const char *t = txt ? txt : "";
    log_record("reply", w->op_name, ret, t, strlen(t));
    pthread_mutex_lock(&w->mtx);
    w->ret = ret; w->text = strdup(t); w->created_ctx = ctx; w->done = 1;
    pthread_cond_signal(&w->cond);
    pthread_mutex_unlock(&w->mtx);
}
static void wb_wait(WaitBox *w) {
    pthread_mutex_lock(&w->mtx);
    while (!w->done) pthread_cond_wait(&w->cond, &w->mtx);
    pthread_mutex_unlock(&w->mtx);
}
static void wb_free(WaitBox *w) {
    free(w->text); pthread_mutex_destroy(&w->mtx); pthread_cond_destroy(&w->cond);
}

static void on_created_cb(int ret, LogosDeliveryCtx *ctx, const char *errMsg, void *ud) {
    wb_finish((WaitBox *)ud, ret, ret == RET_OK ? "created" : (errMsg ? errMsg : "err"), ctx);
}
static void on_reply_cb(int ret, const char *const *reply, const char *errMsg, void *ud) {
    const char *t = (ret == RET_OK)
        ? ((reply && *reply) ? *reply : "ok")
        : (errMsg ? errMsg : "err");
    wb_finish((WaitBox *)ud, ret, t, NULL);
}
static void on_event_cb(int ret, const char *msg, size_t len, void *ud) {
    const char *ev = (const char *)ud;
    log_record("event", ev ? ev : "unknown", ret, msg ? msg : "", len);
}

static void register_listeners(LogosDeliveryCtx *ctx) {
    static const char *EVS[] = {
        "onMessageReceived", "onMessageSent", "onMessagePropagated", "onMessageError",
        "onConnectionStatusChange", "onConnectionChange", "onTopicHealthChange",
        "onNodeError", NULL
    };
    for (int i = 0; EVS[i]; i++) {
        uint64_t id = logosdelivery_add_event_listener(ctx->ptr, EVS[i], on_event_cb, (void *)EVS[i]);
        char b[64];
        snprintf(b, sizeof(b), "listener_id=%llu", (unsigned long long)id);
        log_record("listener", EVS[i], id ? 0 : 1, b, strlen(b));
    }
}

static NSString *handle_cmd(NSDictionary *req) {
    NSString *op = req[@"op"];
    if (!op) return @"{\"ret\":1,\"msg\":\"missing op\"}";

    if ([op isEqualToString:@"ping"]) {
        return [NSString stringWithFormat:@"{\"ret\":0,\"pid\":%d,\"wall_ms\":%lld}", getpid(), (long long)wall_ms()];
    }
    if ([op isEqualToString:@"clock"]) {
        NSString *lbl = req[@"arg"] ?: @"mark";
        log_record("clock", lbl.UTF8String, 0, lbl.UTF8String, strlen(lbl.UTF8String));
        return @"{\"ret\":0,\"msg\":\"logged\"}";
    }
    if ([op isEqualToString:@"set_auto_bg"]) {
        g_auto_bg_pause = [req[@"pause"] intValue];
        g_auto_bg_pause_ms = (uint32_t)[req[@"ms"] unsignedIntValue];
        g_auto_fg_resume = [req[@"resume"] intValue];
        char b[128];
        snprintf(b, sizeof(b), "pause=%d,ms=%u,resume=%d", g_auto_bg_pause, g_auto_bg_pause_ms, g_auto_fg_resume);
        log_record("config", "set_auto_bg", 0, b, strlen(b));
        return @"{\"ret\":0,\"msg\":\"ok\"}";
    }
    if ([op isEqualToString:@"create"]) {
        NSString *cfg = req[@"arg"] ?: @"{}";
        log_record("call", "create", 0, cfg.UTF8String, strlen(cfg.UTF8String));
        WaitBox wb; wb_init(&wb, "create");
        int rc = logosdelivery_ctx_create(cfg.UTF8String, on_created_cb, &wb);
        if (rc == RET_OK) wb_wait(&wb); else wb_finish(&wb, rc, "immediate_err", NULL);
        if (wb.ret == RET_OK && wb.created_ctx) {
            pthread_mutex_lock(&g_ctx_mtx); g_ctx = wb.created_ctx; pthread_mutex_unlock(&g_ctx_mtx);
            register_listeners(wb.created_ctx);
        }
        NSString *out = [NSString stringWithFormat:@"{\"ret\":%d,\"msg\":\"%s\"}", wb.ret, wb.text ?: ""];
        wb_free(&wb);
        return out;
    }

    pthread_mutex_lock(&g_ctx_mtx);
    LogosDeliveryCtx *ctx = g_ctx;
    pthread_mutex_unlock(&g_ctx_mtx);
    if (!ctx) return @"{\"ret\":1,\"msg\":\"no_ctx\"}";

    if ([op isEqualToString:@"start"]) {
        log_record("call", "start", 0, "", 0);
        WaitBox wb; wb_init(&wb, "start");
        int rc = logosdelivery_ctx_start_node(ctx, on_reply_cb, &wb);
        if (rc == RET_OK) wb_wait(&wb); else wb_finish(&wb, rc, "immediate_err", NULL);
        NSString *out = [NSString stringWithFormat:@"{\"ret\":%d,\"msg\":\"%s\"}", wb.ret, wb.text ?: ""];
        wb_free(&wb); return out;
    }
    if ([op isEqualToString:@"subscribe"]) {
        NSString *topic = req[@"arg"] ?: @"/pauseresume/1/test/proto";
        log_record("call", "subscribe", 0, topic.UTF8String, strlen(topic.UTF8String));
        WaitBox wb; wb_init(&wb, "subscribe");
        int rc = logosdelivery_ctx_subscribe(ctx, topic.UTF8String, on_reply_cb, &wb);
        if (rc == RET_OK) wb_wait(&wb); else wb_finish(&wb, rc, "immediate_err", NULL);
        NSString *out = [NSString stringWithFormat:@"{\"ret\":%d,\"msg\":\"%s\"}", wb.ret, wb.text ?: ""];
        wb_free(&wb); return out;
    }
    if ([op isEqualToString:@"pause"]) {
        uint32_t ms = (uint32_t)[req[@"ms"] unsignedIntValue];
        char b[64]; snprintf(b, sizeof(b), "disconnectAfterMs=%u", ms);
        log_record("call", "pause", 0, b, strlen(b));
#ifdef HAS_PAUSE_RESUME
        WaitBox wb; wb_init(&wb, "pause");
        int rc = logosdelivery_ctx_pause(ctx, ms, on_reply_cb, &wb);
        if (rc == RET_OK) wb_wait(&wb); else wb_finish(&wb, rc, "immediate_err", NULL);
        NSString *out = [NSString stringWithFormat:@"{\"ret\":%d,\"msg\":\"%s\"}", wb.ret, wb.text ?: ""];
        wb_free(&wb); return out;
#else
        log_record("reply", "pause", 1, "not_compiled", 12);
        return @"{\"ret\":1,\"msg\":\"not_compiled\"}";
#endif
    }
    if ([op isEqualToString:@"resume"]) {
        log_record("call", "resume", 0, "", 0);
#ifdef HAS_PAUSE_RESUME
        WaitBox wb; wb_init(&wb, "resume");
        int rc = logosdelivery_ctx_resume(ctx, on_reply_cb, &wb);
        if (rc == RET_OK) wb_wait(&wb); else wb_finish(&wb, rc, "immediate_err", NULL);
        NSString *out = [NSString stringWithFormat:@"{\"ret\":%d,\"msg\":\"%s\"}", wb.ret, wb.text ?: ""];
        wb_free(&wb); return out;
#else
        log_record("reply", "resume", 1, "not_compiled", 12);
        return @"{\"ret\":1,\"msg\":\"not_compiled\"}";
#endif
    }
    if ([op isEqualToString:@"send"]) {
        NSString *msg = req[@"arg"] ?: @"{}";
        log_record("call", "send", 0, msg.UTF8String, strlen(msg.UTF8String));
        WaitBox wb; wb_init(&wb, "send");
        int rc = logosdelivery_ctx_send(ctx, msg.UTF8String, on_reply_cb, &wb);
        if (rc == RET_OK) wb_wait(&wb); else wb_finish(&wb, rc, "immediate_err", NULL);
        NSString *out = [NSString stringWithFormat:@"{\"ret\":%d,\"msg\":\"%s\"}", wb.ret, wb.text ?: ""];
        wb_free(&wb); return out;
    }
    if ([op isEqualToString:@"stop"]) {
        log_record("call", "stop", 0, "", 0);
        WaitBox wb; wb_init(&wb, "stop");
        int rc = logosdelivery_ctx_stop_node(ctx, on_reply_cb, &wb);
        if (rc == RET_OK) wb_wait(&wb); else wb_finish(&wb, rc, "immediate_err", NULL);
        NSString *out = [NSString stringWithFormat:@"{\"ret\":%d,\"msg\":\"%s\"}", wb.ret, wb.text ?: ""];
        wb_free(&wb); return out;
    }
    if ([op isEqualToString:@"destroy"]) {
        pthread_mutex_lock(&g_ctx_mtx); g_ctx = NULL; pthread_mutex_unlock(&g_ctx_mtx);
        log_record("call", "destroy", 0, "", 0);
        logosdelivery_ctx_destroy(ctx);
        log_record("reply", "destroy", 0, "destroyed", 9);
        return @"{\"ret\":0,\"msg\":\"destroyed\"}";
    }
    return @"{\"ret\":1,\"msg\":\"unknown_op\"}";
}

// Tiny single-line JSON-over-TCP control server on 127.0.0.1:19191
static void *control_server_thread(void *arg) {
    (void)arg;
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    int yes = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(19191);
    if (bind(srv, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(srv, 16) != 0) {
        log_record("error", "control_server_bind_failed", 1, "", 0);
        return NULL;
    }
    log_record("lifecycle", "control_server_ready_19191", 0, "", 0);

    while (1) {
        int cli = accept(srv, NULL, NULL);
        if (cli < 0) continue;
        char buf[16384];
        ssize_t n = read(cli, buf, sizeof(buf) - 1);
        if (n > 0) {
            buf[n] = '\0';
            @autoreleasepool {
                NSData *data = [NSData dataWithBytes:buf length:(NSUInteger)n];
                NSDictionary *req = [NSJSONSerialization JSONObjectWithData:data options:0 error:nil];
                NSString *resp = req ? handle_cmd(req) : @"{\"ret\":1,\"msg\":\"bad_json\"}";
                NSString *line = [resp stringByAppendingString:@"\n"];
                write(cli, line.UTF8String, strlen(line.UTF8String));
            }
        }
        close(cli);
    }
    return NULL;
}

typedef struct {
    UIBackgroundTaskIdentifier bgTask;
    UIApplication *app;
} BgPauseCtx;

static void on_bg_pause_reply(int ret, const char *const *reply, const char *errMsg, void *ud) {
    BgPauseCtx *bctx = (BgPauseCtx *)ud;
    const char *txt = (ret == RET_OK) ? ((reply && *reply) ? *reply : "ok") : (errMsg ? errMsg : "err");
    log_record("reply", "bg_task_pause", ret, txt, strlen(txt));
    dispatch_async(dispatch_get_main_queue(), ^{
        log_record("lifecycle", "endBackgroundTask_called", ret, txt, strlen(txt));
        [bctx->app endBackgroundTask:bctx->bgTask];
        free(bctx);
    });
}

@interface AppDelegate : UIResponder <UIApplicationDelegate>
@property (strong, nonatomic) UIWindow *window;
@end

@implementation AppDelegate

- (BOOL)application:(UIApplication *)application didFinishLaunchingWithOptions:(NSDictionary *)launchOptions {
    (void)launchOptions;
    NSString *logPath = [NSTemporaryDirectory() stringByAppendingPathComponent:@"logos_ios_events.jsonl"];
    const char *envPath = getenv("LOGOS_IOS_LOG_PATH");
    if (envPath && envPath[0] != '\0') logPath = [NSString stringWithUTF8String:envPath];

    pthread_mutex_lock(&g_log_mtx);
    g_log_fp = fopen(logPath.UTF8String, "a");
    pthread_mutex_unlock(&g_log_mtx);

    log_record("lifecycle", "didFinishLaunching", 0, logPath.UTF8String, strlen(logPath.UTF8String));

    self.window = [[UIWindow alloc] initWithFrame:[[UIScreen mainScreen] bounds]];
    UIViewController *vc = [[UIViewController alloc] init];
    vc.view.backgroundColor = [UIColor systemBackgroundColor];
    self.window.rootViewController = vc;
    [self.window makeKeyAndVisible];

    pthread_t th;
    pthread_create(&th, NULL, control_server_thread, NULL);
    pthread_detach(th);
    return YES;
}

- (void)applicationDidEnterBackground:(UIApplication *)application {
    log_record("lifecycle", "applicationDidEnterBackground", 0, "", 0);
    if (!g_auto_bg_pause) return;

    pthread_mutex_lock(&g_ctx_mtx);
    LogosDeliveryCtx *ctx = g_ctx;
    pthread_mutex_unlock(&g_ctx_mtx);
    if (!ctx) return;

    BgPauseCtx *bctx = malloc(sizeof(BgPauseCtx));
    bctx->app = application;
    bctx->bgTask = [application beginBackgroundTaskWithName:@"LogosPause" expirationHandler:^{
        log_record("lifecycle", "beginBackgroundTask_expired", 1, "", 0);
    }];
    log_record("lifecycle", "beginBackgroundTask_started", 0, "", 0);

#ifdef HAS_PAUSE_RESUME
    char b[64]; snprintf(b, sizeof(b), "disconnectAfterMs=%u", g_auto_bg_pause_ms);
    log_record("call", "bg_task_pause", 0, b, strlen(b));
    logosdelivery_ctx_pause(ctx, g_auto_bg_pause_ms, on_bg_pause_reply, bctx);
#else
    [application endBackgroundTask:bctx->bgTask];
    free(bctx);
#endif
}

- (void)applicationWillEnterForeground:(UIApplication *)application {
    (void)application;
    log_record("lifecycle", "applicationWillEnterForeground", 0, "", 0);
    if (!g_auto_fg_resume) return;
#ifdef HAS_PAUSE_RESUME
    pthread_mutex_lock(&g_ctx_mtx);
    LogosDeliveryCtx *ctx = g_ctx;
    pthread_mutex_unlock(&g_ctx_mtx);
    if (ctx) {
        log_record("call", "fg_resume", 0, "", 0);
        dispatch_async(dispatch_get_global_queue(DISPATCH_QUEUE_PRIORITY_DEFAULT, 0), ^{
            WaitBox wb; wb_init(&wb, "fg_resume");
            int rc = logosdelivery_ctx_resume(ctx, on_reply_cb, &wb);
            if (rc == RET_OK) wb_wait(&wb); else wb_finish(&wb, rc, "immediate_err", NULL);
            wb_free(&wb);
        });
    }
#endif
}

@end

int main(int argc, char *argv[]) {
    @autoreleasepool {
        return UIApplicationMain(argc, argv, nil, NSStringFromClass([AppDelegate class]));
    }
}
