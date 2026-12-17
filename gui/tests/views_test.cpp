#include "models/eventtable.h"
#include "models/nodetable.h"
#include "src/mainwindow.h"
#include "src/style.h"
#include "views/dashboard.h"
#include "views/diagnostics.h"
#include "views/expertconclusion.h"
#include "views/historybar.h"
#include "views/nodeview.h"
#include "widgets/utcrange.h"
#include "widgets/eventhistogram.h"

#include <QComboBox>
#include <QLabel>
#include <QPlainTextEdit>
#include <QPushButton>
#include <QScrollArea>
#include <QScrollBar>
#include <QSortFilterProxyModel>
#include <QStackedWidget>
#include <QTabWidget>
#include <QStyleFactory>
#include <QTableView>
#include <QTcpServer>
#include <QTcpSocket>
#include <QTemporaryDir>
#include <QUrlQuery>
#include <QtTest>

namespace {
const QString execution = "12345678-1234-4234-8234-123456789abc";
const QString first = "2022-01-18T08:00:00Z";
const QString last = "2022-01-18T08:00:10Z";

GroupTick sample(const QString &group, const QString &vote)
{
    auto raw = QJsonObject{
        {"timestamp", first}, {"group", group}, {"complete_hosts", 1}, {"missing_hosts", QJsonArray{"a01n02"}},
        {"r", QJsonObject{{"state","negative"},{"score",0.85},{"threshold",1.1}}},
        {"b", QJsonObject{{"state","positive"},{"score",2.4},{"threshold",1.9}}},
        {"local", QJsonArray{QJsonObject{{"hostname","a01n01"}, {"is_available",true}, {"is_anomaly",false},
                                         {"anomaly_score",0.27}, {"individual_threshold",0.39}}}}};
    auto temporal = QJsonObject{
        {"vote", vote}, {"delta_seconds", 30}, {"r", QJsonObject{{"state","positive"}}},
        {"b", QJsonObject{{"state","positive"}}}, {"i2", QJsonObject{{"state","unknown"}}},
        {"local_i2", QJsonObject{{"state","unknown"},{"available",1},{"anomalous",0}}},
        {"active_votes", QJsonArray{"R","B"}}};
    return GroupTick::parse(QJsonObject{{"raw",raw},{"temporal",temporal}});
}

bool hasLabel(const QWidget &widget, const QString &text)
{
    const auto labels = widget.findChildren<QLabel *>();
    return std::any_of(labels.begin(), labels.end(), [&text](auto *label) { return label->text().contains(text); });
}

QPushButton *findButton(const QWidget &widget, const QString &text, const QString &role = {})
{
    for (auto *button : widget.findChildren<QPushButton *>())
        if (button->text() == text && (role.isEmpty() || button->objectName() == role)) return button;
    return nullptr;
}
}

class ViewsTest final : public QObject {
    Q_OBJECT

private slots:
    void initTestCase()
    {
        QApplication::setStyle(QStyleFactory::create("Fusion"));
        qApp->setStyleSheet(v2::style());
    }

    void expertDialogDropsStaleResponseAndRendersTrace()
    {
        QTcpServer server;
        QVERIFY(server.listen(QHostAddress::LocalHost));
        int requests = 0;
        connect(&server, &QTcpServer::newConnection, this, [&] {
            auto *socket = server.nextPendingConnection();
            connect(socket, &QTcpSocket::readyRead, this, [&, socket] {
                const auto request = socket->readAll();
                if (!request.startsWith("GET /v1/knowledge/conclusion?")) return;
                ++requests;
                if (request.contains("group_id=a01")) return; // Hold the old selection until it is cancelled.
                const bool unknown = request.contains("group_id=a03");
                QJsonArray findings{QJsonObject{{"rule_id", "I04"}, {"scope", "sets"}, {"subject", "a02"},
                    {"summary", "cannot compare"}, {"recommendation", "check IF"}, {"priority_hosts", QJsonArray{"a02n01"}},
                    {"evidence_ids", QJsonArray{"E01"}}}};
                for (int i = 0; i < 10; ++i)
                    findings.append(QJsonObject{{"rule_id", "F06"}, {"scope", QString("physical/%1").arg(i)},
                        {"subject", "missing channel"}, {"summary", "unavailable input"}, {"recommendation", "check IF"}});
                const auto body = QJsonDocument(QJsonObject{
                    {"rules_version", "test-version"},
                    {"context", QJsonObject{{"execution_id", execution}, {"group", unknown ? "a03" : "a02"},
                        {"tick", last}, {"delta_seconds", 30}, {"vote", unknown ? "unknown" : "positive"}}},
                    {"situation", "selected situation"}, {"reasons", QJsonArray{"missing input"}},
                    {"findings", findings},
                    {"evidence", QJsonArray{QJsonObject{{"id", "E01"}, {"group", "a02"}, {"tick", last}, {"summary", "readings"}}}},
                    {"trace", QJsonArray{QJsonObject{{"rule_id", "I04"}, {"scope", "sets"}, {"fact", "set_relation"},
                        {"evidence_ids", QJsonArray{"E01"}}, {"checks", QJsonArray{QJsonObject{{"fact", "comparable"},
                            {"expected", "no"}, {"actual", "no"}, {"passed", true}}}}}}},
                }).toJson(QJsonDocument::Compact);
                socket->write("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: "
                              + QByteArray::number(body.size()) + "\r\n\r\n" + body);
                socket->disconnectFromHost();
            });
        });
        ExpertConclusion dialog;
        const QUrl base(QString("http://127.0.0.1:%1").arg(server.serverPort()));
        dialog.request(base, execution, "a01", readTime(first));
        dialog.open();
        QTRY_COMPARE(requests, 1);
        dialog.request(base, execution, "a02", readTime(last));
        QTRY_VERIFY(dialog.findChild<QLabel *>("expertSituation")->text().contains("selected situation"));
        QCOMPARE(requests, 2);
        QVERIFY(dialog.findChild<QLabel *>("expertContext")->text().contains("a02"));
        QVERIFY(dialog.findChild<QLabel *>("expertReasons")->text().contains("missing input"));
        QVERIFY(dialog.findChild<QLabel *>("expertContext")->text().contains("30"));
        auto *pages = dialog.findChild<QStackedWidget *>("expertPages");
        QCOMPARE(pages->count(), 2);
        QVERIFY(!dialog.findChild<QTabWidget *>());
        QVERIFY(dialog.findChildren<QDialog *>().isEmpty());
        auto *overview = dialog.findChild<QScrollArea *>("expertOverview");
        auto *back = dialog.findChild<QPushButton *>("expertBack");
        auto *close = dialog.findChild<QPushButton *>("expertClose");
        const auto entries = overview->findChildren<QPushButton *>("expertMore");
        QCOMPARE(entries.size(), 11);
        QVERIFY(!entries.first()->accessibleName().isEmpty());
        dialog.resize(510, 390);
        QTRY_VERIFY(overview->verticalScrollBar()->maximum() > 0);
        overview->ensureWidgetVisible(entries.last());
        const int position = overview->verticalScrollBar()->value();
        entries.last()->click();
        QCOMPARE(pages->currentIndex(), 1);
        QVERIFY(!hasLabel(*pages->currentWidget(), "readings"));
        back->click();
        QCOMPARE(pages->currentIndex(), 0);
        QCOMPARE(overview->verticalScrollBar()->value(), position);
        QCOMPARE(dialog.focusWidget(), entries.last());
        entries.first()->click();
        QVERIFY(hasLabel(*pages->currentWidget(), QStringLiteral("Вывод и рекомендация")));
        QVERIFY(hasLabel(*pages->currentWidget(), "check IF"));
        QVERIFY(!hasLabel(*pages->currentWidget(), "E01"));
        QVERIFY(!hasLabel(*pages->currentWidget(), "readings"));
        auto *trace = dialog.findChild<QPlainTextEdit *>("expertTrace");
        auto *technical = dialog.findChild<QPushButton *>("expertTechnical");
        QVERIFY(!trace->isVisible() && trace->document()->isEmpty());
        technical->click();
        QVERIFY(trace->isVisible());
        QVERIFY(trace->toPlainText().contains("I04") && trace->toPlainText().contains("E01"));
        QVERIFY(trace->toPlainText().contains("comparable"));
        QVERIFY(trace->toPlainText().contains("readings") && trace->toPlainText().contains("a02n01"));
        technical->click();
        QVERIFY(!trace->isVisible());
        QCOMPARE(requests, 2);
        technical->setFocus();
        QTest::keyClick(technical, Qt::Key_Escape);
        QVERIFY(!dialog.isVisible());
        dialog.open();
        QCOMPARE(pages->currentIndex(), 1);
        close->click();
        QVERIFY(!dialog.isVisible());
        dialog.open();
        QVERIFY(dialog.close());
        QVERIFY(!dialog.isVisible());
        QCOMPARE(requests, 2);
        dialog.request(base, execution, "a03", readTime(last));
        dialog.open();
        auto *status = dialog.findChild<QLabel *>("expertStatus");
        QTRY_COMPARE(status->text(), QStringLiteral("Неопределённый итог"));
        QCOMPARE(pages->currentIndex(), 0);
        QCOMPARE(requests, 3);
    }

    void expertConclusionInSavedSummitJournal()
    {
        const auto root = qEnvironmentVariable("CAD_KNOWLEDGE_HISTORY_ROOT");
        if (root.isEmpty()) QSKIP("CAD_KNOWLEDGE_HISTORY_ROOT is required for the saved Summit GUI test");
        QTemporaryDir profile;
        QVERIFY(profile.isValid());
        QSettings::setDefaultFormat(QSettings::IniFormat);
        QSettings::setPath(QSettings::IniFormat, QSettings::UserScope, profile.path());
        QCoreApplication::setOrganizationName("ClusterMonitorExpertTest");
        const auto runs = readManagedRuns(root, 18086, 1000);
        QCOMPARE(runs.size(), 1);
        QVERIFY(runs.first().snapshot);
        MainWindow window(runs.first().connection, {}, runs);
        window.configureArchiveApi(QUrl(qEnvironmentVariable("CAD_KNOWLEDGE_HISTORY_API")));
        window.show();
        auto *pages = window.findChild<QStackedWidget *>("mainPages");
        auto *open = findButton(*pages->currentWidget(), QStringLiteral("Открыть ›"));
        QVERIFY(open);
        open->click();
        emit window.findChild<Dashboard *>()->journalSelected();
        auto *events = window.findChild<Events *>();
        auto *table = events->findChild<QTableView *>("journalTable");
        QTRY_VERIFY_WITH_TIMEOUT(table->model()->rowCount() > 0, 10000);
        const auto id = qEnvironmentVariable("CAD_KNOWLEDGE_HISTORY_EVENT");
        auto *sorted = qobject_cast<QSortFilterProxyModel *>(table->model());
        QVERIFY(sorted);
        auto *eventModel = dynamic_cast<EventTable *>(sorted->sourceModel());
        QVERIFY(eventModel);
        const int row = eventModel->rowOf(id);
        QVERIFY(row >= 0);
        table->setCurrentIndex(sorted->mapFromSource(eventModel->index(row, 0)));
        auto *button = events->findChild<QPushButton *>("eventExpert");
        QTRY_VERIFY(button->isEnabled());
        button->click();
        auto *dialog = window.findChild<ExpertConclusion *>("expertConclusion");
        QVERIFY(dialog);
        const auto details = [dialog](const QString &title) -> QPushButton * {
            for (auto *button : dialog->findChildren<QPushButton *>("expertMore"))
                if (button->accessibleName().contains(title)) return button;
            return nullptr;
        };
        const auto hasCell = [dialog](const QString &fragment) {
            for (auto *table : dialog->findChildren<QTableView *>("expertEvidenceTable"))
                for (int row = 0; row < table->model()->rowCount(); ++row)
                    for (int col = 0; col < table->model()->columnCount(); ++col)
                        if (table->model()->index(row, col).data().toString().contains(fragment)) return true;
            return false;
        };
        const auto sets = QStringLiteral("Частичное совпадение R и IF");
        const auto peer = QStringLiteral("Согласованное межгрупповое отклонение R");
        const auto physical = QStringLiteral("Температура GPU ниже диапазона D1");
        QTRY_VERIFY_WITH_TIMEOUT(details(sets) && details(peer) && details(physical), 10000);
        QVERIFY(hasLabel(*dialog, QStringLiteral("Температурных отклонений — 3")));
        QVERIFY(hasLabel(*dialog, QStringLiteral("Приоритет — a12n11")));
        const auto actions = dialog->findChildren<QLabel *>("expertAction");
        QVERIFY(!actions.isEmpty());
        for (qsizetype i = 0; i < actions.size(); ++i) {
            QVERIFY(actions[i]->text().startsWith(QString("%1. ").arg(i + 1)));
            QVERIFY(!actions[i]->text().contains(QStringLiteral("обеих групп")));
            QVERIFY(!actions[i]->text().contains(QStringLiteral("этого узла")));
        }
        dialog->findChild<QPushButton *>("expertRunInfo")->click();
        QVERIFY(hasLabel(*dialog, id));
        dialog->findChild<QPushButton *>("expertRunInfo")->click();
        auto *back = dialog->findChild<QPushButton *>("expertBack");
        details(sets)->click();
        QVERIFY(hasCell(QStringLiteral("Оба метода")) && hasCell("a12n11"));
        QVERIFY(hasCell("a12n15") && hasCell("a12n03"));
        const auto *nodeTable = dialog->findChild<QTableView *>("expertEvidenceTable")->model();
        QCOMPARE(nodeTable->columnCount(), 3);
        QCOMPARE(nodeTable->index(0, 1).data().toString(), QStringLiteral("1"));
        QVERIFY(hasLabel(*dialog, QStringLiteral("Канал R — Средняя температура GPU")));
        dialog->findChild<QPushButton *>("expertTechnical")->click();
        const auto *setsTrace = dialog->findChild<QPlainTextEdit *>("expertTrace");
        QVERIFY(setsTrace->toPlainText().contains("a12n15") && setsTrace->toPlainText().contains("a12n03"));
        back->click();
        details(physical)->click();
        QVERIFY(hasCell("a12n11") && hasCell(QStringLiteral("Ниже границы")));
        QVERIFY(!hasCell("E04") && hasLabel(*dialog, QStringLiteral("Суммарная мощность GPU")));
        QVERIFY(hasCell(QStringLiteral("В диапазоне")) && hasCell("366,80"));
        QVERIFY(hasLabel(*dialog, QStringLiteral("статистический диапазон по опорным данным")));
        auto *measurement = dialog->findChild<QTableView *>("expertEvidenceTable")->model();
        QVERIFY(measurement->headerData(0, Qt::Horizontal, Qt::TextAlignmentRole).toInt() & Qt::AlignLeft);
        QVERIFY(measurement->headerData(2, Qt::Horizontal, Qt::TextAlignmentRole).toInt() & Qt::AlignRight);
        dialog->findChild<QPushButton *>("expertTechnical")->click();
        const auto *physicalTrace = dialog->findChild<QPlainTextEdit *>("expertTrace");
        QVERIFY(physicalTrace->toPlainText().contains("gpu_total_W") && physicalTrace->toPlainText().contains("median_d1"));
        QVERIFY(hasLabel(*dialog, "08:02:40"));
        back->click();
        details(peer)->click();
        QVERIFY(hasCell("a13") && hasCell("a16") && hasCell("a13n02") && hasCell("a16n10"));
        const auto *peerTable = dialog->findChild<QTableView *>("expertEvidenceTable")->model();
        QCOMPARE(peerTable->rowCount(), 5);
        QCOMPARE(peerTable->columnCount(), 3);
        QCOMPARE(peerTable->headerData(1, Qt::Horizontal).toString(), QStringLiteral("Число узлов R"));
        QVERIFY(hasLabel(*dialog, QStringLiteral("Критерий — R")));
        QVERIFY(hasLabel(*dialog, QStringLiteral("Направление — Ниже опорного значения")));
        QVERIFY(hasLabel(*dialog, QStringLiteral("Всего узлов-свидетелей R — 13")));
        QVERIFY(!hasLabel(*dialog, "C01") && !hasCell("E10"));
        dialog->findChild<QPushButton *>("expertTechnical")->click();
        const auto *trace = dialog->findChild<QPlainTextEdit *>("expertTrace");
        QVERIFY(trace->isVisible());
        for (const auto &scope : {"peer/a13", "peer/a14", "peer/a15", "peer/a16"}) {
            QVERIFY(trace->toPlainText().contains(QString("C01 · %1").arg(scope)));
            QVERIFY(trace->toPlainText().contains(QString("C02 · %1").arg(scope)));
        }
        QVERIFY(!trace->toPlainText().contains("I02"));

        dialog->reject();
        findButton(*events, QStringLiteral("Открыть в диагностике"))->click();
        auto *groupButton = window.findChild<QPushButton *>("groupExpert");
        QTRY_VERIFY(groupButton->isVisible() && groupButton->isEnabled());
        groupButton->click();
        QTRY_VERIFY_WITH_TIMEOUT(details(sets) && details(sets)->isVisible(), 10000);
        details(sets)->click();
        QVERIFY(hasLabel(*dialog, "a12n11"));
    }

    void viewNavigationAndModeLabel()
    {
        QTemporaryDir profile;
        QSettings::setDefaultFormat(QSettings::IniFormat);
        QSettings::setPath(QSettings::IniFormat, QSettings::UserScope, profile.path());
        QCoreApplication::setOrganizationName("ClusterMonitorTest");
        MainWindow window({QUrl("http://127.0.0.1:1"), execution, 1000}, "0");
        window.show();
        auto *stack = window.findChild<QStackedWidget *>("mainPages");
        auto *workspace = window.findChild<QStackedWidget *>("workspaceTabs");
        QVERIFY(stack && workspace);
        QCOMPARE(stack->count(), 6);
        QCOMPARE(workspace->count(), 4);
        QCOMPARE(stack->currentIndex(), 0);
        for (auto *button : window.findChildren<QPushButton *>("navButton"))
            if (button->text() == QStringLiteral("Онлайн-мониторинг")) button->click();
        QCOMPARE(stack->currentIndex(), 1);
        QVERIFY(hasLabel(window, QStringLiteral("MAX")));
        auto *dashboard = window.findChild<Dashboard *>();
        QVERIFY(dashboard);
        emit dashboard->journalSelected();
        QCOMPARE(workspace->currentIndex(), 2);
        findButton(window, QStringLiteral("←"), "routeBack")->click();
        QCOMPARE(workspace->currentIndex(), 0);
    }

    void fixedWorkspaceAndRunContext()
    {
        ReviewRun archive;
        archive.connection = {QUrl("http://127.0.0.1:1"), execution, 1000};
        archive.name = archive.shortName = "Archive";
        archive.speed = "0";
        archive.start = readTime(first);
        archive.end = archive.start.addSecs(60);
        archive.verified = true;
        ReviewRun online = archive;
        online.connection.execution = "22222222-2222-4222-8222-222222222222";
        online.speed = "1";
        online.onlineSimulation = true;
        MainWindow window(archive.connection, {}, {archive, online});
        window.show();
        auto *pages = window.findChild<QStackedWidget *>("mainPages");
        QVERIFY(pages);
        auto *open = findButton(*pages->currentWidget(), QStringLiteral("Открыть ›"));
        QVERIFY(open);
        open->click();
        auto *time = window.findChild<QWidget *>("workspaceTime");
        auto *tabBar = window.findChild<QWidget *>("workspaceRoute");
        auto *body = window.findChild<QScrollArea *>("workspaceBody");
        auto *timeline = window.findChild<HistoryBar *>();
        auto *diagnostics = window.findChild<Diagnostics *>();
        QVERIFY(time && tabBar && body && timeline && diagnostics);
        QCoreApplication::processEvents();
        const auto frame = [&window, time, tabBar, body] {
            QList<QRect> bounds;
            for (auto *widget : {time, tabBar, static_cast<QWidget *>(body)})
                bounds << QRect(widget->mapTo(&window, QPoint{}), widget->size());
            return bounds;
        };
        const auto before = frame();
        timeline->selectTime(readTime(last));
        diagnostics->selectGroup("a14");
        diagnostics->setOptions(2, 2);
        const auto checkGeometry = [&] {
            QCoreApplication::processEvents();
            QCOMPARE(frame(), before);
            QVERIFY(!timeline->at().isValid());
        };
        emit window.findChild<Dashboard *>()->groupSelected("a14");
        checkGeometry();
        emit diagnostics->nodeSelected("a14n04");
        checkGeometry();
        findButton(window, QStringLiteral("←"), "routeBack")->click();
        emit diagnostics->journalSelected("a14");
        checkGeometry();
        findButton(window, QStringLiteral("←"), "routeBack")->click();
        checkGeometry();
        auto *live = findButton(window, QStringLiteral("Онлайн-мониторинг"), "navButton");
        QVERIFY(live);
        live->click();
        QVERIFY(findButton(window, QStringLiteral("Выбрать время"), "soft")->isVisible());
        QVERIFY(!findButton(window, QStringLiteral("Выбрать время"), "soft")->isEnabled());
        emit timeline->followRequested(false);
        QVERIFY(findButton(window, QStringLiteral("К текущему"), "soft")->isVisible());
        diagnostics->setOptions(2, 0);
        findButton(window, QStringLiteral("К текущему"), "soft")->click();
        QVERIFY(findButton(window, QStringLiteral("Выбрать время"), "soft")->isVisible());
        QCOMPARE(diagnostics->interval(), 1);
        findButton(window, QStringLiteral("Главная"), "navButton")->click();
        open->click();
        QVERIFY(!timeline->at().isValid());
        QCOMPARE(diagnostics->selectedGroup(), QString("a14"));
        QCOMPARE(diagnostics->criterion(), 2);
        QCOMPARE(diagnostics->interval(), 2);
    }

    void physicalCacheIsolatedAcrossNodesAndExecutions()
    {
        const QString secondExecution = "22222222-2222-4222-8222-222222222222";
        QTcpServer server;
        QVERIFY(server.listen(QHostAddress::LocalHost));
        QList<QString> requests;
        connect(&server, &QTcpServer::newConnection, this, [&] {
            auto *socket = server.nextPendingConnection();
            connect(socket, &QTcpSocket::readyRead, socket, [&, socket] {
                if (socket->property("answered").toBool() || !socket->canReadLine()) return;
                socket->setProperty("answered", true);
                const auto path = QUrl::fromEncoded(socket->readLine().split(' ').value(1));
                const QUrlQuery query(path);
                const auto owner = query.queryItemValue("execution_id");
                const auto host = query.queryItemValue("host_id");
                requests << path.path() + '|' + owner + '|' + host;
                const double power = owner == secondExecution ? 345.6 : host.endsWith("02") ? 234.5 : 123.4;
                QJsonArray values;
                for (int i = 0; i < 18; ++i) values.append(i == 2 ? QJsonValue(power) : QJsonValue());
                const auto body = QJsonDocument(QJsonObject{
                    {"execution_id", owner}, {"source_sha256", owner},
                    {"profile_sha256", "test-profile"}, {"provenance", "stream_archive"},
                    {"items", QJsonArray{QJsonObject{{"time", first}, {"status", "available"}, {"values", values}}}}
                }).toJson(QJsonDocument::Compact);
                socket->write("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: "
                              + QByteArray::number(body.size()) + "\r\n\r\n" + body);
                socket->disconnectFromHost();
            });
        });

        NodeView node;
        node.configure(QUrl(QString("http://127.0.0.1:%1").arg(server.serverPort())));
        node.show();
        const auto moment = readTime(first);
        const QStringList hosts{"a01n01", "a01n02"};
        node.selectNode(hosts.first());
        node.refresh(hosts, moment, moment, execution);
        QTRY_VERIFY(hasLabel(node, QStringLiteral("123.4\u00a0Вт")));
        node.selectNode(hosts.last());
        node.refresh(hosts, moment, moment, execution);
        QVERIFY(!hasLabel(node, QStringLiteral("123.4\u00a0Вт")));
        QTRY_VERIFY(hasLabel(node, QStringLiteral("234.5\u00a0Вт")));
        node.refresh(hosts, moment, moment, secondExecution);
        QVERIFY(!hasLabel(node, QStringLiteral("234.5\u00a0Вт")));
        QTRY_VERIFY(hasLabel(node, QStringLiteral("345.6\u00a0Вт")));
        QCOMPARE(requests, (QList<QString>{
            "/v1/telemetry|" + execution + "|a01n01",
            "/v1/telemetry|" + execution + "|a01n02",
            "/v1/telemetry|" + secondExecution + "|a01n02"
        }));
    }

    void separatesCriteriaAndNodeAbsence()
    {
        MonitorStore store;
        store.summary = {{"group_count",4}};
        store.insert(QList<GroupTick>{sample("a01", "positive"), sample("a02", "negative"), sample("a03", "unknown")});
        const auto at = readTime(first);
        Dashboard dashboard;
        dashboard.refresh(store, at);
        QStringList cards;
        for (const auto *button : dashboard.findChildren<QPushButton *>("groupButton")) cards << button->accessibleName();
        QCOMPARE(cards.size(), 4);
        QVERIFY(cards.at(0).contains(QStringLiteral("Аномалия")));
        QVERIFY(cards.at(1).contains(QStringLiteral("Норма")));
        QVERIFY(cards.at(2).contains(QStringLiteral("Неопределённо")));
        QVERIFY(cards.at(3).contains(QStringLiteral("Нет результата")));

        Diagnostics diagnostics;
        diagnostics.refresh(store, at, at, readTime(last));
        QVERIFY(hasLabel(diagnostics, QStringLiteral("Исходное состояние · Норма")));
        QVERIFY(hasLabel(diagnostics, QStringLiteral("После временной обработки · Аномалия")));
        QVERIFY(hasLabel(diagnostics, QStringLiteral("δ 30 с")));
        diagnostics.show();
        auto *table = diagnostics.findChild<QTableView *>("ifTable");
        QVERIFY(table && !table->isVisible());
        diagnostics.setOptions(1, 1);
        diagnostics.refresh(store, at, at, readTime(last));
        QVERIFY(!table->isVisible());
        QVERIFY(hasLabel(diagnostics, QStringLiteral("критерий B оценивает группу целиком")));
        QVERIFY(hasLabel(diagnostics, QStringLiteral("Динамика критерия B")));
        diagnostics.setOptions(2, 1);
        diagnostics.refresh(store, at, at, readTime(last));
        QVERIFY(table->isVisible());
        QVERIFY(hasLabel(diagnostics, QStringLiteral("Динамика критерия I2")));
        NodeTable nodes;
        nodes.setTick(store.tickAt("a01", at));
        QCOMPARE(nodes.rowCount(), 2);
        QCOMPARE(nodes.data(nodes.index(0, 1), Qt::DisplayRole).toString(), QStringLiteral("Норма"));
        QCOMPARE(nodes.data(nodes.index(1, 1), Qt::DisplayRole).toString(), QStringLiteral("Нет результата"));
    }

    void eventIntervalsAndHistoryGrid()
    {
        const auto start = readTime(first);
        const auto end = readTime(last);
        HistoryBar bar;
        bar.setBounds(start, end.addSecs(600));
        bar.setRange(start, end, start.addSecs(19));
        QCOMPARE(bar.at(), end);
        bar.selectTime(start.addSecs(9));
        QCOMPARE(bar.at(), start);

        const AnomalyEvent event{"abc", "a01", start, end, QJsonObject{
            {"duration_seconds",10}, {"vote_segments",QJsonArray{QJsonObject{{"votes","R+B"}}}}}};
        EventTable events;
        events.replace({{event.id, event}}, "a01", start, end);
        QCOMPARE(events.rowCount(), 1);
        QCOMPARE(events.data(events.index(0, 4), Qt::DisplayRole).toString(), QStringLiteral("R · B"));
        events.replace({{event.id, event}}, "a01", start, end, "I2");
        QCOMPARE(events.rowCount(), 0);
        events.replace({{event.id, event}}, {}, start.addSecs(-10), start, "R");
        QCOMPARE(events.rowCount(), 0);
        QVERIFY(EventTable::csv({event}).contains("\"abc\",\"a01\""));
        events.replace({{event.id, event}}, "a02", start, end);
        QCOMPARE(events.rowCount(), 0);
        events.replace({{event.id, event}}, {}, end, end.addSecs(10));
        QCOMPARE(events.rowCount(), 0);

        MonitorStore store;
        store.insert(QList<AnomalyEvent>{event});
        Events journal;
        journal.refresh(store, start, end.addSecs(30));
        QSignalSpy signal(&journal, &Events::eventSelected);
        findButton(journal, QStringLiteral("Открыть в диагностике"), "primary")->click();
        QCOMPARE(signal.size(), 1);
        QCOMPARE(signal.first().at(0).toString(), QString("a01"));
        QCOMPARE(signal.first().at(1).toDateTime(), start);
        QCOMPARE(signal.first().at(2).toDateTime(), end);
    }

    void validatesUtcPeriodAndSelectsHistogramBin()
    {
        const auto start = QDateTime::fromString("2022-01-18T23:59:00Z", Qt::ISODate);
        const auto end = start.addSecs(120);
        UtcRange range("Начало", "Конец");
        range.setBounds(start, end);
        range.setPeriod(start, end);
        QCOMPARE(range.from(), start);
        QCOMPARE(range.to(), end);
        QVERIFY(range.validate(10));
        range.setPeriod(start.addSecs(1), end);
        QVERIFY(!range.validate(10));
        range.setPeriod(end, start);
        QVERIFY(!range.validate());
        EventHistogram histogram;
        histogram.resize(800, 131);
        histogram.setData({start.addSecs(1)}, start, end, {}, {});
        QSignalSpy selection(&histogram, &EventHistogram::intervalSelected);
        QTest::mouseClick(&histogram, Qt::LeftButton, {}, QPoint(30, 80));
        QCOMPARE(selection.size(), 1);
        QCOMPARE(selection.first().first().toDateTime(), start);
    }
};

QTEST_MAIN(ViewsTest)
#include "views_test.moc"
