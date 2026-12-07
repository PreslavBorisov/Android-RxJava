package bg.course.rxcatalog;

import android.app.Activity;
import android.os.Bundle;
import android.os.Looper;
import android.os.SystemClock;
import android.util.Log;
import android.view.ViewGroup;
import android.widget.Button;
import android.widget.CheckBox;
import android.widget.EditText;
import android.widget.LinearLayout;
import android.widget.ScrollView;
import android.widget.TextView;
import android.text.TextWatcher;
import android.text.Editable;

import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;
import io.reactivex.rxjava3.android.schedulers.AndroidSchedulers;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.disposables.CompositeDisposable;
import io.reactivex.rxjava3.schedulers.Schedulers;
import io.reactivex.rxjava3.subjects.PublishSubject;

public final class MainActivity extends Activity {
    private static final String TAG = "RxCatalog";
    private final CompositeDisposable active = new CompositeDisposable();
    private final CompositeDisposable demo = new CompositeDisposable();
    private final PublishSubject<String> queries = PublishSubject.create();
    private final PublishSubject<SearchEngine.Category> categories = PublishSubject.create();
    private final ArrayDeque<String> visibleTrace = new ArrayDeque<>();
    private final long started = SystemClock.elapsedRealtime();
    private EditText query;
    private CheckBox fruit;
    private TextView results;
    private TextView journal;

    @Override public void onCreate(Bundle saved) {
        super.onCreate(saved);
        ScrollView scroll = new ScrollView(this);
        LinearLayout content = new LinearLayout(this);
        content.setOrientation(LinearLayout.VERTICAL);
        int padding = Math.round(20 * getResources().getDisplayMetrics().density);
        content.setPadding(padding, padding, padding, padding);
        content.setFocusableInTouchMode(true);
        scroll.addView(content);

        TextView heading = new TextView(this);
        heading.setText("Реактивен каталог");
        heading.setTextSize(26);
        content.addView(heading);

        query = new EditText(this);
        query.setId(100);
        query.setSingleLine(true);
        query.setHint("Търсене, напр. ap");
        content.addView(query, ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.WRAP_CONTENT);
        fruit = new CheckBox(this);
        fruit.setId(101);
        fruit.setText("Само плодове");
        content.addView(fruit);
        results = new TextView(this);
        results.setTextSize(18);
        results.setMinLines(5);
        content.addView(results);

        addButton(content, "Бърз вход", () -> {
            demo.clear();
            query.setText("q");
            fruit.setChecked(false);
            demo.add(Observable.intervalRange(0, 3, 0, 100, TimeUnit.MILLISECONDS,
                    AndroidSchedulers.mainThread())
                    .subscribe(index -> query.setText(new String[]{"a", "ap", "app"}[index.intValue()]),
                            error -> trace("demo error " + error)));
        });
        addButton(content, "Замяна на активна заявка", () -> {
            demo.clear();
            fruit.setChecked(false);
            query.setText("ca");
            demo.add(Observable.timer(600, TimeUnit.MILLISECONDS, AndroidSchedulers.mainThread())
                    .subscribe(ignored -> query.setText("pep"), error -> trace("demo error " + error)));
        });
        addButton(content, "Грешка", () -> setQuery("error"));
        addButton(content, "Възстановяване", () -> setQuery("ap"));
        addButton(content, "Бавна заявка", () -> setQuery("slow"));
        addButton(content, "Затвори екрана", this::finish);

        TextView logTitle = new TextView(this);
        logTitle.setText("Диагностика на интерфейса");
        logTitle.setTextSize(17);
        content.addView(logTitle);
        journal = new TextView(this);
        journal.setTextIsSelectable(true);
        content.addView(journal);

        query.addTextChangedListener(new TextWatcher() {
            @Override public void beforeTextChanged(CharSequence value, int start, int count, int after) {}
            @Override public void onTextChanged(CharSequence value, int start, int before, int count) {
                queries.onNext(value.toString());
            }
            @Override public void afterTextChanged(Editable value) {}
        });
        fruit.setOnCheckedChangeListener((button, checked) -> categories.onNext(selectedCategory()));
        setContentView(scroll);
    }

    private void addButton(LinearLayout content, String label, Runnable action) {
        Button button = new Button(this);
        button.setText(label);
        button.setAllCaps(false);
        button.setOnClickListener(view -> action.run());
        content.addView(button);
    }

    private void setQuery(String value) {
        demo.clear();
        // Clear first so that the same demo can be repeated after an error.
        query.setText("");
        query.setText(value);
    }

    private SearchEngine.Category selectedCategory() {
        return fruit.isChecked() ? SearchEngine.Category.FRUIT : SearchEngine.Category.ALL;
    }

    @Override protected void onStart() {
        super.onStart();
        trace("lifecycle onStart");
        active.add(SearchEngine.search(queries.startWithItem(query.getText().toString()),
                categories.startWithItem(selectedCategory()), Schedulers.computation(),
                Schedulers.io(), AndroidSchedulers.mainThread(), this::trace)
                .subscribe(this::render, error -> {
                    Log.e(TAG, "unexpected stream error", error);
                    results.setText("Потокът е прекъснат. Отворете екрана отново.");
                }));
    }

    private void render(SearchEngine.State state) {
        if (Looper.myLooper() != Looper.getMainLooper()) {
            throw new IllegalStateException("UI update outside the main thread");
        }
        String entry = trace("ui " + state.status + " " + state.rows);
        visibleTrace.addLast(entry);
        if (visibleTrace.size() > 8) visibleTrace.removeFirst();
        journal.setText(android.text.TextUtils.join("\n", visibleTrace));
        results.setText(state.rows.isEmpty() ? state.message
                : state.message + "\n" + android.text.TextUtils.join("\n", state.rows));
    }

    @Override protected void onStop() {
        trace("lifecycle onStop");
        demo.clear();
        active.clear();
        super.onStop();
    }

    @Override protected void onDestroy() {
        demo.dispose();
        active.dispose();
        trace("lifecycle onDestroy");
        super.onDestroy();
    }

    private String trace(String message) {
        String line = (SystemClock.elapsedRealtime() - started) + " ms ["
                + Thread.currentThread().getName() + "] " + message;
        Log.i(TAG, line);
        return line;
    }
}
