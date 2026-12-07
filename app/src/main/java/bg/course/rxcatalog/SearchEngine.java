package bg.course.rxcatalog;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Scheduler;
import io.reactivex.rxjava3.functions.Consumer;

final class SearchEngine {
    static final long QUIET_MS = 300;
    static final long SOURCE_MS = 900;

    enum Category { ALL, FRUIT, VEGETABLE }
    enum Status { IDLE, WAITING, RESULTS, ERROR }

    static final class State {
        final Status status;
        final List<String> rows;
        final String message;

        State(Status status, List<String> rows, String message) {
            this.status = status;
            this.rows = Collections.unmodifiableList(new ArrayList<>(rows));
            this.message = message;
        }

        static State empty(Status status, String message) {
            return new State(status, Collections.emptyList(), message);
        }
    }

    private static final class Request {
        final String query;
        final Category category;

        Request(String query, Category category) {
            this.query = query;
            this.category = category;
        }

        @Override public boolean equals(Object other) {
            if (!(other instanceof Request)) return false;
            Request request = (Request) other;
            return query.equals(request.query) && category == request.category;
        }

        @Override public int hashCode() {
            return Objects.hash(query, category);
        }

        @Override public String toString() {
            return query + "/" + category;
        }
    }

    private static final class Entry {
        final String name;
        final Category category;

        Entry(String name, Category category) {
            this.name = name;
            this.category = category;
        }
    }

    private static final List<Entry> CATALOG = Arrays.asList(
            new Entry("Apple", Category.FRUIT),
            new Entry("Apricot", Category.FRUIT),
            new Entry("Pineapple", Category.FRUIT),
            new Entry("Banana", Category.FRUIT),
            new Entry("Carrot", Category.VEGETABLE),
            new Entry("Cabbage", Category.VEGETABLE),
            new Entry("Potato", Category.VEGETABLE),
            new Entry("Pepper", Category.VEGETABLE));

    static Observable<State> search(Observable<String> queries,
            Observable<Category> categories, Scheduler clock, Scheduler worker,
            Scheduler observer, Consumer<String> trace) {
        return Observable.combineLatest(
                queries.map(value -> value.trim().toLowerCase(Locale.ROOT)),
                categories, Request::new)
                .distinctUntilChanged()
                .doOnNext(request -> trace.accept("request " + request))
                .switchMap(request -> {
                    if (request.query.length() < 2) {
                        return Observable.just(State.empty(Status.IDLE, "Въведете поне 2 знака."));
                    }
                    return Observable.timer(QUIET_MS, TimeUnit.MILLISECONDS, clock)
                            .flatMap(ignored -> load(request, worker, trace))
                            .map(rows -> new State(Status.RESULTS, rows, "Резултати: " + rows.size()))
                            .onErrorReturn(error -> State.empty(Status.ERROR, error.getMessage()))
                            .observeOn(observer)
                            .startWithItem(State.empty(Status.WAITING, "Търсене…"))
                            .doOnDispose(() -> trace.accept("cancel request " + request));
                });
    }

    private static Observable<List<String>> load(Request request, Scheduler worker,
            Consumer<String> trace) {
        return Observable.defer(() -> {
            trace.accept("source start " + request);
            return Observable.timer("slow".equals(request.query) ? 4500 : SOURCE_MS,
                            TimeUnit.MILLISECONDS, worker)
                    .flatMap(ignored -> {
                        if ("error".equals(request.query)) {
                            return Observable.error(new IllegalStateException("Демонстрационна грешка."));
                        }
                        return Observable.fromIterable(CATALOG)
                                .filter(entry -> request.category == Category.ALL
                                        || entry.category == request.category)
                                .filter(entry -> entry.name.toLowerCase(Locale.ROOT).contains(request.query))
                                .map(entry -> entry.name)
                                .toList()
                                .toObservable();
                    })
                    .doOnNext(rows -> trace.accept("source result " + request + " " + rows))
                    .doOnError(error -> trace.accept("source error " + request))
                    .doOnDispose(() -> trace.accept("source disposed " + request));
        }).subscribeOn(worker);
    }

    private SearchEngine() {}
}
