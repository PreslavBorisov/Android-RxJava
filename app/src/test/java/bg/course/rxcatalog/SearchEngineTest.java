package bg.course.rxcatalog;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import io.reactivex.rxjava3.observers.TestObserver;
import io.reactivex.rxjava3.schedulers.TestScheduler;
import io.reactivex.rxjava3.subjects.BehaviorSubject;
import org.junit.Test;

public final class SearchEngineTest {
    private final TestScheduler clock = new TestScheduler();
    private final TestScheduler ui = new TestScheduler();
    private final BehaviorSubject<String> query = BehaviorSubject.createDefault("");
    private final BehaviorSubject<SearchEngine.Category> category =
            BehaviorSubject.createDefault(SearchEngine.Category.ALL);
    private final List<String> trace = new ArrayList<>();
    private final TestObserver<SearchEngine.State> output =
            SearchEngine.search(query, category, clock, clock, ui, trace::add).test();

    @Test public void burstStartsOnlyTheFinalSearch() {
        query.onNext("a");
        advance(100);
        query.onNext("ap");
        advance(100);
        query.onNext("app");
        advance(299);
        assertEquals(0, sourceStarts());
        advance(1);
        assertEquals(1, sourceStarts());
        advance(900);
        output.assertValueCount(4); // Initial idle, idle for "a", waiting for "ap" and "app".
        ui.triggerActions();
        assertEquals(Arrays.asList("Apple", "Pineapple"), last().rows);
        query.onNext(" APP ");
        advance(1500);
        assertEquals(1, sourceStarts());
    }

    @Test public void categoryCancelsRunningSourceAndFiltersRows() {
        query.onNext("aP");
        advance(450);
        category.onNext(SearchEngine.Category.VEGETABLE);
        advance(1200);
        ui.triggerActions();
        assertTrue(trace.contains("source disposed ap/ALL"));
        assertTrue(trace.stream().noneMatch(line -> line.startsWith("source result ap/ALL")));
        assertEquals(Collections.emptyList(), last().rows);
        assertEquals(SearchEngine.Status.RESULTS, last().status);
    }

    @Test public void errorAllowsNextQueryInSameSubscription() {
        query.onNext("error");
        advance(1200);
        ui.triggerActions();
        assertEquals(SearchEngine.Status.ERROR, last().status);
        query.onNext("ca");
        advance(1200);
        ui.triggerActions();
        assertEquals(Arrays.asList("Carrot", "Cabbage"), last().rows);
        output.assertNoErrors().assertNotComplete();
    }

    @Test public void disposalCancelsTheSourceAndQueuedDelivery() {
        query.onNext("ca");
        advance(450);
        output.dispose();
        advance(2000);
        ui.triggerActions();
        assertTrue(trace.contains("source disposed ca/ALL"));
        output.assertValueCount(2).assertNoErrors();
    }

    @Test public void newQueryDiscardsAResultAlreadyQueuedForUi() {
        query.onNext("ca");
        advance(1200);
        assertTrue(trace.stream().anyMatch(line -> line.startsWith("source result ca/ALL")));
        query.onNext("p");
        ui.triggerActions();
        output.assertValueCount(3);
        assertEquals(SearchEngine.Status.IDLE, last().status);
    }

    private void advance(long millis) {
        clock.advanceTimeBy(millis, TimeUnit.MILLISECONDS);
    }

    private long sourceStarts() {
        return trace.stream().filter(line -> line.startsWith("source start")).count();
    }

    private SearchEngine.State last() {
        return output.values().get(output.values().size() - 1);
    }
}
