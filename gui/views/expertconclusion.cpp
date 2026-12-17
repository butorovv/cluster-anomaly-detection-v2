#include "expertconclusion.h"
#include "viewhelpers.h"

#include <QFrame>
#include <QCoreApplication>
#include <QEvent>
#include <QMap>
#include <QHeaderView>
#include <QJsonArray>
#include <QJsonDocument>
#include <QLocale>
#include <QPlainTextEdit>
#include <QPushButton>
#include <QResizeEvent>
#include <QScreen>
#include <QScrollArea>
#include <QScrollBar>
#include <QSet>
#include <QShowEvent>
#include <QStackedWidget>
#include <QStandardItemModel>
#include <QStyle>
#include <QTableView>
#include <QTextDocument>
#include <QTextOption>
#include <QTimer>
#include <QVBoxLayout>
#include <algorithm>

namespace {
QString tr(const char *text)
{
    return QCoreApplication::translate("ExpertConclusion", text);
}

QString field(const QJsonObject &object, const char *key)
{
    return object.value(QLatin1String(key)).toString();
}

QStringList strings(const QJsonValue &value)
{
    QStringList result;
    for (const auto &item : value.toArray()) {
        const auto text = item.toString();
        if (!text.isEmpty()) result << text;
    }
    return result;
}

const QLocale &expertLocale()
{
    static const QLocale locale(QLocale::Russian, QLocale::Russia);
    return locale;
}

QString number(const QJsonValue &value)
{
    return value.isDouble() ? expertLocale().toString(value.toDouble(), 'f', 2) : tr("—");
}

QLabel *label(const QString &message, const char *name = "expertText")
{
    auto *widget = plainLabel(message);
    widget->setObjectName(QLatin1String(name));
    widget->setTextInteractionFlags(Qt::TextSelectableByMouse);
    auto policy = widget->sizePolicy();
    policy.setHorizontalPolicy(QSizePolicy::Ignored);
    widget->setSizePolicy(policy);
    return widget;
}

void addText(QVBoxLayout *layout, const QString &message, const char *name = "expertText")
{
    if (!message.isEmpty()) layout->addWidget(label(message, name));
}

QPushButton *button(const QString &title, const char *name, const char *style)
{
    auto *widget = new QPushButton(title);
    widget->setObjectName(QLatin1String(name));
    widget->setProperty("expertButton", style);
    widget->setAutoDefault(false);
    return widget;
}

void divider(QVBoxLayout *layout)
{
    auto *line = new QFrame;
    line->setObjectName("expertDivider");
    line->setFixedHeight(1);
    layout->addWidget(line);
}

void clear(QVBoxLayout *layout)
{
    while (auto *item = layout->takeAt(0)) {
        delete item->widget();
        delete item;
    }
}

class ExpertScrollArea final : public QScrollArea {
public:
    void setContent(QWidget *body)
    {
        setWidget(body);
        body->installEventFilter(this);
        viewport()->installEventFilter(this);
        updateContentHeight();
    }

private:
    bool eventFilter(QObject *watched, QEvent *event) override
    {
        if ((watched == widget() && event->type() == QEvent::LayoutRequest) ||
            (watched == viewport() && event->type() == QEvent::Resize)) updateContentHeight();
        return QScrollArea::eventFilter(watched, event);
    }

    void updateContentHeight()
    {
        if (heightPending_) return;
        heightPending_ = true;
        QTimer::singleShot(0, this, [this] {
            heightPending_ = false;
            auto *body = widget();
            const auto *layout = body->layout();
            // Scroll the page instead of squeezing its wrapped labels and table rows.
            const int wrappedHeight = layout->totalHeightForWidth(viewport()->width());
            const int height = wrappedHeight >= 0 ? wrappedHeight : layout->totalSizeHint().height();
            if (body->minimumHeight() != height) body->setMinimumHeight(height);
        });
    }

    bool heightPending_ = false;
};

QVBoxLayout *scrollPage(QStackedWidget *pages, QScrollArea *&scroll, const char *name)
{
    auto *page = new ExpertScrollArea;
    scroll = page;
    scroll->setObjectName(QLatin1String(name));
    scroll->setFrameShape(QFrame::NoFrame);
    scroll->setWidgetResizable(true);
    scroll->setHorizontalScrollBarPolicy(Qt::ScrollBarAlwaysOff);
    scroll->setFocusPolicy(Qt::NoFocus);
    auto *body = new QWidget;
    body->setObjectName("expertPageBody");
    auto *layout = new QVBoxLayout(body);
    layout->setContentsMargins(26, 18, 26, 20);
    layout->setSpacing(10);
    layout->setAlignment(Qt::AlignTop);
    page->setContent(body);
    pages->addWidget(scroll);
    return layout;
}

QString viewTime(const QJsonValue &value)
{
    const auto parsed = readTime(value);
    return parsed.isValid() ? timeText(value) : QString{};
}

QString shortTime(const QJsonValue &value)
{
    const auto parsed = readTime(value);
    return parsed.isValid() ? parsed.toUTC().toString("HH:mm:ss 'UTC'") : tr("—");
}

QString channelTitle(const QString &name)
{
    const QMap<QString, QString> titles{
        {"gpu_mean_C", tr("Средняя температура GPU")}, {"cpu_mean_C", tr("Средняя температура CPU")},
        {"gpu_total_W", tr("Суммарная мощность GPU")}, {"cpu_total_W", tr("Суммарная мощность CPU")},
        {"psu_ac_total_W", tr("Входная мощность PSU")},
    };
    return titles.value(name, name);
}

QString findingTitle(const QJsonObject &finding, const QJsonObject &details)
{
    const auto rule = field(finding, "rule_id");
    if (rule == "F03") {
        const auto component = field(details, "component");
        const auto sign = field(details.value("temperature").toObject(), "class");
        if (!component.isEmpty() && sign == "down") return tr("Температура %1 ниже диапазона D1").arg(component);
        if (!component.isEmpty() && sign == "up") return tr("Температура %1 выше диапазона D1").arg(component);
    }
    const QMap<QString, QString> titles{
        {"F01", tr("Однонаправленное отклонение температуры и мощности")},
        {"F02", tr("Разнонаправленное отклонение температуры и мощности")},
        {"F03", tr("Температура вне диапазона D1")}, {"F04", tr("Мощность вне диапазона D1")},
        {"F05", tr("Совместное отклонение мощности PSU и компонента")},
        {"F06", tr("Сравнение температуры и мощности недоступно")},
        {"F07", tr("Температура и мощность внутри диапазонов D1")},
        {"S01", tr("IF-отклонения только внутри группы")}, {"S02", tr("IF-отклонения в нескольких группах")},
        {"S03", tr("IF-отклонения только вне группы")}, {"S04", tr("Масштаб IF-отклонений не установлен")},
        {"S05", tr("Масштаб IF-отклонений и приоритет группы")},
        {"C01", tr("Совпадение решений по времени")}, {"C02", tr("Согласованное межгрупповое отклонение R")},
        {"C03", tr("Различия межгрупповых R-отклонений")}, {"C04", tr("Лаг между исходными тактами R")},
        {"C05", tr("Сопоставление межгрупповых R-отклонений недоступно")},
        {"I01", tr("Полное совпадение R и IF")}, {"I02", tr("Частичное совпадение R и IF")},
        {"I03", tr("R и IF не пересекаются")}, {"I04", tr("Сопоставление R и IF недоступно")},
        {"D01", tr("Свидетельство с предыдущего такта")}, {"D02", tr("Групповое отклонение без локализации R")},
        {"D03", tr("Решение детектора неопределённо")}, {"D04", tr("Одно свидетельство без подтверждения аномалии")},
        {"D05", tr("Результат отсутствует")},
    };
    return titles.value(rule, field(finding, "subject"));
}

QJsonObject byId(const QJsonArray &records, const QString &id)
{
    for (const auto &entry : records) {
        const auto record = entry.toObject();
        if (field(record, "id") == id) return record;
    }
    return {};
}

QString stepKey(const QString &scope, const QString &id)
{
    return scope + QChar(0x1f) + id;
}

QString stepKey(const QJsonObject &step)
{
    return stepKey(field(step, "scope"), field(step, "rule_id"));
}

// The API identifies producers explicitly. Matching by scope prevents a peer's
// C01 step from being attached to the C02 step of a different pair.
QList<qsizetype> stepsFor(const QJsonArray &trace, QSet<QString> wanted)
{
    QList<qsizetype> ordered;
    for (qsizetype index = trace.size(); index > 0;) {
        const auto step = trace[--index].toObject();
        if (!wanted.remove(stepKey(step))) continue;
        ordered.prepend(index);
        for (const auto &item : step.value("checks").toArray()) {
            const auto producer = field(item.toObject(), "producer");
            if (!producer.isEmpty()) wanted.insert(stepKey(field(step, "scope"), producer));
        }
    }
    return ordered;
}

using Rows = QList<QStringList>;

class EvidenceTable final : public QTableView {
public:
    EvidenceTable(const QStringList &headers, const Rows &rows, const QList<int> &numeric,
                  const QList<int> &weights) : headers_(headers), weights_(weights)
    {
        setObjectName("expertEvidenceTable");
        auto *items = new QStandardItemModel(0, headers.size(), this);
        items->setHorizontalHeaderLabels(headers);
        for (int column = 0; column < headers.size(); ++column)
            items->setHeaderData(column, Qt::Horizontal,
                int((numeric.contains(column) ? Qt::AlignRight : Qt::AlignLeft) | Qt::AlignVCenter), Qt::TextAlignmentRole);
        for (const auto &row : rows) {
            QList<QStandardItem *> cells;
            for (qsizetype i = 0; i < row.size(); ++i) {
                auto *cell = new QStandardItem(row[i]);
                cell->setToolTip(row[i]);
                cell->setTextAlignment((numeric.contains(i) ? Qt::AlignRight : Qt::AlignLeft) | Qt::AlignVCenter);
                cells << cell;
            }
            items->appendRow(cells);
        }
        setModel(items);
        setEditTriggers(NoEditTriggers);
        setSelectionMode(NoSelection);
        setFocusPolicy(Qt::NoFocus);
        setWordWrap(true);
        setTextElideMode(Qt::ElideNone);
        setSizePolicy(QSizePolicy::Ignored, QSizePolicy::Fixed);
        setMaximumWidth(qMin(790, 155 * int(headers.size()) + (weights.isEmpty() ? 0 : 155)));
        horizontalHeader()->setSectionResizeMode(QHeaderView::Fixed);
        horizontalHeader()->setMinimumSectionSize(0);
        verticalHeader()->hide();
        verticalHeader()->setMinimumSectionSize(26);
        setShowGrid(false);
        setHorizontalScrollBarPolicy(Qt::ScrollBarAlwaysOff);
        setVerticalScrollBarPolicy(Qt::ScrollBarAlwaysOff);
        fitRows();
    }

private:
    void resizeEvent(QResizeEvent *event) override
    {
        QTableView::resizeEvent(event);
        if (event->size().width() == event->oldSize().width() || resizePending_) return;
        resizePending_ = true;
        QTimer::singleShot(0, this, [this] { resizePending_ = false; fitRows(); });
    }

    void fitRows()
    {
        QList<int> minimum;
        int total = 0;
        int weight = 0;
        for (int i = 0; i < headers_.size(); ++i) {
            minimum << qMax(42, horizontalHeader()->fontMetrics().horizontalAdvance(headers_[i]) + 18);
            total += minimum.last();
            weight += weights_.value(i, 1);
        }
        const int available = viewport()->width();
        int assigned = 0;
        for (int i = 0; i < minimum.size(); ++i) {
            const int width = i == minimum.size() - 1 ? available - assigned
                : available < total ? available * minimum[i] / total
                : minimum[i] + (available - total) * weights_.value(i, 1) / weight;
            setColumnWidth(i, width);
            assigned += width;
        }
        resizeRowsToContents();
        const auto metrics = fontMetrics();
        for (int row = 0; row < model()->rowCount(); ++row) {
            int height = rowHeight(row);
            for (int column = 0; column < headers_.size(); ++column) {
                const auto text = model()->index(row, column).data().toString();
                const int width = qMax(1, columnWidth(column) - 20);
                const int lines = metrics.boundingRect(QRect(0, 0, width, 0), Qt::TextWordWrap, text).height();
                height = qMax(height, lines + 16);
            }
            setRowHeight(row, height);
        }
        setFixedHeight(horizontalHeader()->height() + verticalHeader()->length() + 2 * frameWidth() + 2);
    }
    QStringList headers_;
    QList<int> weights_;
    bool resizePending_ = false;
};

void addTable(QVBoxLayout *layout, const QStringList &heads, const Rows &rows,
              const QList<int> &numeric = {}, const QList<int> &weights = {})
{
    if (!rows.isEmpty()) layout->addWidget(new EvidenceTable(heads, rows, numeric, weights));
}

QString direction(const QJsonValue &value)
{
    return value.toInt() < 0 ? tr("Ниже опорного значения") : value.toInt() > 0 ? tr("Выше опорного значения") : tr("—");
}

QString evidenceContext(const QJsonObject &evidence)
{
    QStringList fields{field(evidence, "id"), field(evidence, "group"), viewTime(evidence.value("tick"))};
    fields.removeAll(QString{});
    return fields.join(" · ");
}

QString state(const QString &value)
{
    if (value == "positive") return tr("Положительный");
    if (value == "negative") return tr("Отрицательный");
    if (value == "unknown") return tr("Неопределённый");
    return tr("Недоступен");
}

QJsonObject firstEvidence(const QList<QJsonObject> &evidence, const QString &kind)
{
    for (const auto &record : evidence)
        if (field(record, "kind") == kind) return record;
    return {};
}

QStringList physicalKeys()
{
    return {"temperature", "power", "psu", "gpu_power", "cpu_power"};
}

QString physicalPosition(const QJsonObject &channel)
{
    const auto classification = field(channel, "class");
    if (classification == "up") return tr("выше границы D1");
    if (classification == "down") return tr("ниже границы D1");
    if (classification == "within") {
        const auto value = channel.value("value"), median = channel.value("median_d1");
        if (value.isDouble() && median.isDouble()) {
            if (value.toDouble() > median.toDouble()) return tr("в диапазоне D1, выше медианы");
            if (value.toDouble() < median.toDouble()) return tr("в диапазоне D1, ниже медианы");
            return tr("в диапазоне D1, на медиане");
        }
        return tr("в диапазоне D1");
    }
    return {};
}

QString measurements(QVBoxLayout *layout, const QList<QJsonObject> &records, const QString &rule)
{
    QStringList channels, limits;
    QMap<QString, Rows> rows;
    for (const auto &record : records) {
        const auto data = record.value("details").toObject();
        const auto host = field(data, "host");
        for (const auto &key : physicalKeys()) {
            const auto channel = data.value(key).toObject();
            const auto name = field(channel, "channel");
            if (name.isEmpty()) continue;
            auto reason = field(channel, "reason");
            if (reason == QStringLiteral("вырожденная нулевая граница D1"))
                reason = tr("расчёт по D1 дал нулевую границу");
            if (!reason.isEmpty() && (key == "temperature" || key == "power")) {
                const auto message = tr("%1 — %2").arg(channelTitle(name), reason);
                if (!limits.contains(message)) limits << message;
            }
            const auto classification = field(channel, "class");
            const auto actual = channel.value("value");
            const auto median = channel.value("median_d1");
            const auto band = channel.value("q99_d1");
            const bool companion = classification == "within" && ((key == "power" && rule == "F03") ||
                rule == "F06" ||
                (key == "temperature" && rule == "F04") || ((key == "power" || key == "temperature") && rule == "F07"));
            if (!reason.isEmpty() || (classification != "up" && classification != "down" && !companion) ||
                !actual.isDouble() || !median.isDouble() || !band.isDouble()) continue;
            if (!rows.contains(name)) channels << name;
            rows[name] << QStringList{host, number(actual), number(median.toDouble() - band.toDouble()),
                number(median.toDouble() + band.toDouble()), classification == "up" ? tr("Выше границы")
                    : classification == "down" ? tr("Ниже границы") : tr("В диапазоне")};
            if (classification == "within") {
                const auto position = physicalPosition(channel);
                const auto separator = position.indexOf(", ");
                if (separator >= 0) rows[name].last().last() += position.mid(separator);
            }
        }
    }
    for (const auto &channel : channels) {
        const auto unit = channel.endsWith("_C") ? tr("°C") : tr("Вт");
        addText(layout, tr("%1, %2").arg(channelTitle(channel), unit), "expertSubheading");
        addTable(layout, {tr("Узел"), tr("Измерено"), tr("Нижняя D1"), tr("Верхняя D1"), tr("Оценка")},
            rows.value(channel), {1, 2, 3}, {1, 1, 1, 1, 2});
    }
    if (!channels.isEmpty())
        addText(layout, tr("D1 — статистический диапазон по опорным данным. Эксплуатационные пределы оборудования определяются отдельно."), "expertNote");
    return limits.join(", ");
}

QString percent(const QJsonValue &positive, const QJsonValue &known)
{
    if (!positive.isDouble() || !known.isDouble() || known.toInt() <= 0) return tr("—");
    return expertLocale().toString(100.0 * positive.toDouble() / known.toDouble(), 'f', 1);
}

QString counted(const QJsonValue &value)
{
    return value.isDouble() ? expertLocale().toString(value.toInt()) : tr("—");
}

QString observed(const QJsonValue &known, const QJsonValue &expected)
{
    return expected.isDouble() ? tr("%1 / %2").arg(counted(known), counted(expected)) : counted(known);
}

void spatialTable(QVBoxLayout *layout, const QJsonObject &data, const QJsonObject &context)
{
    if (!data.contains("inside_known")) return;
    const auto inside = data.value("inside_known");
    const auto outside = data.value("outside_known");
    const auto outsideExpected = data.value("outside_expected");
    const int otherGroups = context.value("groups").toInt() - 1;
    const auto insideExpected = otherGroups > 0 && outsideExpected.toInt() >= otherGroups &&
        outsideExpected.toInt() % otherGroups == 0 ? QJsonValue(outsideExpected.toInt() / otherGroups) : QJsonValue{};
    const auto insideNodes = data.value("positive_hosts");
    const auto insidePositive = QJsonValue(int(insideNodes.toArray().size()));
    const auto outsidePositive = data.value("outside_positive");
    addTable(layout, {tr("Область"), tr("Узлов с IF-отклонениями"), tr("Доля, %"), tr("Покрытие")}, {
        {tr("Внутри %1").arg(field(context, "group")), counted(insidePositive), percent(insidePositive, inside), observed(inside, insideExpected)},
        {tr("Вне %1").arg(field(context, "group")), counted(outsidePositive), percent(outsidePositive, outside), observed(outside, outsideExpected)},
    }, {1, 2, 3});
    addText(layout, tr("Доли рассчитаны среди узлов с доступным IF-решением."), "expertNote");
}

QString peerSignature(const QString &rule, const QJsonObject &fields)
{
    if (rule == "C01") return rule;
    if (rule != "C02" && rule != "C03" && rule != "C04") return {};
    QStringList signature{rule};
    for (const auto &side : {QStringLiteral("target"), QStringLiteral("peer")}) {
        const auto time = fields.value(side + "_r_time").toString();
        const auto channel = fields.value(side + "_r_channel").toString();
        const auto sign = fields.value(side + "_r_direction");
        if (time.isEmpty() || channel.isEmpty() || !sign.isDouble()) return {};
        signature << time << channel << QString::number(sign.toInt());
    }
    return signature.join('/');
}

QString physicalSignature(const QString &rule, const QJsonObject &record)
{
    const auto details = record.value("details").toObject();
    if (!rule.startsWith('F') || field(details, "host").isEmpty()) return {};
    QStringList signature{rule, field(details, "component"), field(record, "tick")};
    const auto keys = rule == "F05" ? QStringList{"psu", "gpu_power", "cpu_power"} : QStringList{"temperature", "power"};
    for (const auto &key : keys) {
        const auto channel = details.value(key).toObject();
        signature << field(channel, "channel") << field(channel, "class") << field(channel, "reason");
    }
    return signature.join('/');
}

struct PeerRow {
    QString name;
    QString channel;
    QString sign;
    QString tick;
    QJsonValue witnesses;
};

QString labeled(const QString &label, const QString &value)
{
    return tr("%1 — %2").arg(label, value);
}

QList<PeerRow> peerRows(const QList<QJsonObject> &records)
{
    QList<PeerRow> members;
    QSet<QString> seen;
    for (const auto &record : records) {
        const auto data = record.value("details").toObject();
        for (const auto &side : {QStringLiteral("target"), QStringLiteral("peer")}) {
            const auto name = side == "target" ? field(record, "group") : field(data, "peer_group");
            if (name.isEmpty() || seen.contains(name)) continue;
            seen.insert(name);
            const auto hosts = data.value(side + "_r_hosts");
            const auto sign = data.value(side + "_r_direction");
            members << PeerRow{name, channelTitle(data.value(side + "_r_channel").toString()),
                sign.isDouble() ? direction(sign) : QString{}, viewTime(data.value(side + "_r_time")), hosts};
        }
    }
    return members;
}

void peerTable(QVBoxLayout *layout, const QList<QJsonObject> &records, const QString &rule)
{
    const auto members = peerRows(records);
    if (members.isEmpty()) return;
    const auto &first = members.first();
    const auto common = [&](const QString PeerRow::*column) {
        return !(first.*column).isEmpty() && std::all_of(members.cbegin(), members.cend(),
            [column, &first](const PeerRow &row) { return row.*column == first.*column; });
    };
    const bool comparable = rule != "C01" && rule != "C05";
    const bool sharedChannel = common(&PeerRow::channel);
    const bool sharedSign = common(&PeerRow::sign);
    const bool sharedTick = common(&PeerRow::tick);
    QStringList header{tr("Группа")};
    QStringList shared;
    if (comparable) {
        shared << labeled(tr("Критерий"), rule == "C02" ? tr("R · согласованное отклонение")
            : rule == "C03" ? tr("R · разные проявления") : tr("R · разные исходные такты"));
        if (sharedChannel) shared << labeled(tr("Канал"), first.channel); else header << tr("Канал R");
        if (sharedSign) shared << labeled(tr("Направление"), first.sign); else header << tr("Направление");
        if (sharedTick) shared << labeled(tr("Исходный такт"), first.tick); else header << tr("Исходный такт R");
        addText(layout, shared.join('\n'), "expertText");
    }
    const int countColumn = int(header.size());
    header << tr("Число узлов R") << tr("Узлы-свидетели R");
    Rows rows;
    for (const auto &row : members) {
        QStringList values{row.name};
        if (comparable) {
            if (!sharedChannel) values << (row.channel.isEmpty() ? tr("—") : row.channel);
            if (!sharedSign) values << (row.sign.isEmpty() ? tr("—") : row.sign);
            if (!sharedTick) values << (row.tick.isEmpty() ? tr("—") : row.tick);
        }
        const auto names = strings(row.witnesses);
        values << (row.witnesses.isArray() ? expertLocale().toString(names.size()) : tr("—"))
               << (names.isEmpty() ? tr("—") : names.join(", "));
        rows << values;
    }
    QList<int> weights(header.size(), 1);
    weights.last() = 5;
    addTable(layout, header, rows, {countColumn}, weights);
}

QString setChannel(const QJsonObject &sets)
{
    const QStringList names{"gpu_total_W", "cpu_total_W", "psu_ac_total_W", "gpu_mean_C", "cpu_mean_C"};
    return channelTitle(names.value(sets.value("r").toObject().value("channel").toInt(-1)));
}

void setTable(QVBoxLayout *layout, const QJsonObject &record)
{
    const auto sets = record.value("details").toObject();
    if (!sets.contains("intersection")) return;
    const bool comparable = sets.value("comparable").toBool();
    Rows rows;
    const auto addNodes = [&](const QString &title, const char *key) {
        const auto nodes = strings(sets.value(QLatin1String(key)));
        rows << QStringList{title, expertLocale().toString(nodes.size()), nodes.isEmpty() ? tr("—") : nodes.join(", ")};
    };
    if (comparable) {
        addNodes(tr("Оба метода"), "intersection");
        addNodes(tr("Только R"), "only_r");
        addNodes(tr("Только IF"), "only_if");
    } else {
        addNodes(tr("Отмечены R"), "r_hosts");
        addNodes(tr("Отмечены IF"), "if_hosts");
    }
    addTable(layout, {tr("Результат"), tr("Число"), tr("Узлы")}, rows, {1}, {2, 1, 5});
    if (!comparable)
        addText(layout, tr("Известных IF-решений на такте R — %1.").arg(counted(sets.value("if_known"))), "expertNote");
    QStringList source;
    const auto channel = setChannel(sets);
    if (!channel.isEmpty()) source << labeled(tr("Канал R"), channel);
    const auto sign = sets.value("r").toObject().value("direction");
    if (sign.toInt() != 0) source << labeled(tr("Направление"), direction(sign));
    const auto time = viewTime(record.value("tick"));
    if (!time.isEmpty()) source << labeled(tr("Исходный такт R"), time);
    const auto i2 = sets.value("i2_witness_time");
    if (readTime(i2).isValid() && readTime(i2) != readTime(record.value("tick")))
        source << labeled(tr("Исходный такт I2"), viewTime(i2));
    addText(layout, source.join('\n'), "expertNote");
}

void decisionTable(QVBoxLayout *layout, const QJsonObject &data)
{
    if (!data.contains("r")) return;
    Rows rows;
    for (const auto &criterion : {QStringLiteral("R"), QStringLiteral("B"), QStringLiteral("I2")}) {
        const auto entry = data.value(criterion.toLower()).toObject();
        rows << QStringList{criterion, state(field(entry, "state")), shortTime(entry.value("witness_time"))};
    }
    addTable(layout, {tr("Критерий"), tr("Голос"), tr("Исходный такт")}, rows);
}

QString priorityNodes(QStringList nodes)
{
    nodes.removeDuplicates();
    constexpr int visibleNodes = 5;
    if (nodes.size() <= visibleNodes) return nodes.join(", ");
    return tr("%1 и ещё %2").arg(nodes.mid(0, visibleNodes).join(", ")).arg(nodes.size() - visibleNodes);
}

QStringList peerWitnesses(const QList<PeerRow> &members)
{
    QStringList hosts;
    for (const auto &member : members) hosts << strings(member.witnesses);
    hosts.removeDuplicates();
    return hosts;
}

QString peerAction(const QString &rule, const QJsonObject &record, const QJsonObject &context)
{
    const auto pair = record.value("details").toObject();
    const auto channel = channelTitle(field(pair, "target_r_channel"));
    const auto tick = shortTime(pair.value("target_r_time"));
    if (rule == "C01")
        return tr("Начните сравнение решений групп с %1.").arg(shortTime(context.value("tick")));
    if (rule == "C02" && !channel.isEmpty())
        return tr("Сравните измерения канала «%1» у узлов-свидетелей на %2 и соседних тактах. Совпадение отклонений не доказывает общей физической причины.")
            .arg(channel, tick);
    if (rule == "C03")
        return tr("На %1 проверьте указанные каналы и направления R отдельно для каждой группы.").arg(tick);
    if (rule == "C04")
        return tr("Сверьте исходные такты %1 и %2 со временем решения %3 и окном δ = %4 с.")
            .arg(tick, shortTime(pair.value("peer_r_time")), shortTime(context.value("tick")), counted(context.value("delta_seconds")));
    return {};
}

QString physicalAction(const QString &rule, const QJsonObject &record)
{
    const auto data = record.value("details").toObject();
    const auto temp = channelTitle(field(data.value("temperature").toObject(), "channel"));
    const auto power = channelTitle(field(data.value("power").toObject(), "channel"));
    const auto tick = shortTime(record.value("tick"));
    if (rule == "F01" && !temp.isEmpty() && !power.isEmpty())
        return tr("Сопоставьте «%1» и «%2» на %3. При наличии журнала заданий сверьте контекст нагрузки.").arg(temp, power, tick);
    if (rule == "F02" && !temp.isEmpty() && !power.isEmpty())
        return tr("Сверьте синхронность и качество измерений на %1, затем отдельно проверьте ряды «%2» и «%3».").arg(tick, temp, power);
    if (rule == "F03" && !temp.isEmpty())
        return tr("Проверьте «%1» на %2 и соседних тактах.").arg(temp, tick);
    if (rule == "F04" && !power.isEmpty())
        return tr("Сопоставьте «%1» с входной мощностью PSU на %2.").arg(power, tick);
    if (rule == "F05") {
        QStringList components;
        for (const auto *key : {"gpu_power", "cpu_power"}) {
            const auto part = data.value(key).toObject();
            const auto sign = field(part, "class");
            if (sign == "up" || sign == "down") components << channelTitle(field(part, "channel"));
        }
        if (!components.isEmpty())
            return tr("Сравните «%1» с входной мощностью PSU в окне вокруг %2. Проверьте направления по всем доступным рядам CPU и GPU.")
                .arg(components.join(tr("» и «")), tick);
    }
    return {};
}

QString setsAction(const QString &rule, const QJsonObject &record)
{
    const auto sets = record.value("details").toObject();
    const auto channel = setChannel(sets);
    if (!sets.value("comparable").toBool() || channel.isEmpty()) return {};
    const auto tick = shortTime(record.value("tick"));
    if (rule == "I03")
        return tr("Начните с узлов R по каналу «%1» на %2. Узлы IF, если они есть, проверьте отдельно по локальным рядам.").arg(channel, tick);
    auto action = tr("Начните с общих узлов на %1, сопоставив «%2» и локальные ряды IF.").arg(tick, channel);
    if (rule == "I02") {
        const bool onlyR = !strings(sets.value("only_r")).isEmpty();
        const bool onlyIF = !strings(sets.value("only_if")).isEmpty();
        if (onlyR && onlyIF) action += ' ' + tr("Затем проверьте узлы только R по тому же каналу, а узлы только IF — по локальным рядам.");
        else if (onlyR) action += ' ' + tr("Затем проверьте узлы только R по тому же каналу.");
        else if (onlyIF) action += ' ' + tr("Затем проверьте узлы только IF по локальным рядам.");
    }
    return action;
}

QString spatialAction(const QString &rule, const QJsonObject &data, const QJsonObject &context)
{
    const auto group = field(context, "group");
    const auto tick = shortTime(context.value("tick"));
    QStringList groups = strings(data.value("outside_positive_groups"));
    // Archive entries carry the group followed by its full witness list in parentheses.
    for (auto &entry : groups) entry = entry.section(" (", 0, 0);
    const auto outside = priorityNodes(groups);
    if (rule == "S01")
        return tr("Начните с IF-узлов группы %1 на %2.").arg(group, tick);
    if (rule == "S02" || rule == "S05") {
        const auto first = rule == "S05" ? tr("Начните с группы %1. Затем сравните её IF-узлы с внешними на %2").arg(group, tick)
            : tr("Сопоставьте IF-узлы группы %1 и внешних групп на %2").arg(group, tick);
        return first + (outside.isEmpty() ? QStringLiteral(".") : tr(" (%1).").arg(outside));
    }
    if (rule == "S03")
        return tr("На %1 проверьте внешние IF-отклонения (%2) отдельно от свидетельств R и B группы %3.").arg(tick, outside, group);
    if (rule == "S04")
        return tr("Проверьте покрытие IF на %1 и повторите оценку, когда появятся решения по недостающим узлам.").arg(tick);
    return {};
}

QString decisionAction(const QString &rule, const QJsonObject &data, const QJsonObject &context)
{
    const auto witness = [&](const char *name) { return shortTime(data.value(name).toObject().value("witness_time")); };
    if (rule == "D02" && witness("i2") != tr("—") && witness("b") != tr("—"))
        return tr("Проверьте доступные IF-узлы на %1, затем сравните с групповым свидетельством B на %2.").arg(witness("i2"), witness("b"));
    if (rule == "D01")
        return tr("Сначала проверьте показания на исходных тактах свидетельств, затем на выбранном такте %1. Сверьте возраст с δ = %2 с.")
            .arg(shortTime(context.value("tick")), counted(context.value("delta_seconds")));
    return {};
}

QList<QJsonObject> findingEvidence(const QJsonArray &findings, const QList<qsizetype> &members, const QJsonArray &evidence)
{
    QSet<QString> seen;
    QList<QJsonObject> records;
    for (auto index : members)
        for (const auto &id : strings(findings[index].toObject().value("evidence_ids"))) {
            if (seen.contains(id)) continue;
            seen.insert(id);
            const auto record = byId(evidence, id);
            if (!record.isEmpty()) records << record;
        }
    return records;
}

QString overviewResult(const QJsonObject &finding, const QList<QJsonObject> &evidence, const QStringList &priority)
{
    const auto rule = field(finding, "rule_id");
    const auto selectedNodes = priorityNodes(priority);
    if (rule.startsWith('S')) {
        const auto data = firstEvidence(evidence, "if_coverage").value("details").toObject();
        if (data.contains("inside_known")) {
            const auto inside = data.value("inside_known");
            const auto outside = data.value("outside_known");
            const auto hosts = data.value("positive_hosts");
            const auto positive = QJsonValue(int(hosts.toArray().size()));
            const auto widePositive = data.value("outside_positive");
            const auto area = [](const QString &name, const QJsonValue &n, const QJsonValue &known) {
                const auto share = percent(n, known);
                return tr("%1 %2 из %3%4").arg(name, counted(n), counted(known),
                    share == tr("—") ? QString{} : tr(" (%1 %)").arg(share));
            };
            return area(tr("Внутри"), positive, inside) + " · " + area(tr("Вне"), widePositive, outside);
        }
    } else if (rule.startsWith('F')) {
        QSet<QString> temperatures, powers;
        for (const auto &record : evidence) {
            const auto data = record.value("details").toObject();
            for (const auto &key : physicalKeys()) {
                const auto channel = data.value(key).toObject();
                const auto value = field(channel, "class");
                if (value != "up" && value != "down") continue;
                auto &count = key == "temperature" ? temperatures : powers;
                count.insert(field(data, "host") + "/" + field(channel, "channel"));
            }
        }
        QStringList amounts;
        if (!temperatures.isEmpty()) amounts << tr("Температурных отклонений — %1").arg(temperatures.size());
        if (!powers.isEmpty()) amounts << tr("Выходов мощности за D1 — %1").arg(powers.size());
        if (rule == "F06" || rule == "F07" || amounts.isEmpty()) amounts << field(finding, "summary");
        if (!selectedNodes.isEmpty()) amounts << selectedNodes;
        return amounts.join(" · ");
    } else if (rule.startsWith('I')) {
        const auto sets = firstEvidence(evidence, "r_if_sets").value("details").toObject();
        if (sets.value("comparable").toBool()) {
            auto line = tr("Оба метода — %1 · только R — %2 · только IF — %3")
                .arg(sets.value("intersection").toArray().size()).arg(sets.value("only_r").toArray().size())
                .arg(sets.value("only_if").toArray().size());
            if (!selectedNodes.isEmpty()) line += tr(" · Приоритет — %1").arg(selectedNodes);
            return line;
        }
    } else if (rule.startsWith('C')) {
        const auto members = peerRows(evidence);
        if (!members.isEmpty()) {
            const auto hosts = peerWitnesses(members);
            QString line = (rule == "C02" ? tr("Групп с согласованным R — %1") : tr("Групп с общим положительным тактом — %1")).arg(members.size());
            if (!hosts.isEmpty()) line += tr(" · Узлов R по доступным данным — %1").arg(hosts.size());
            if (rule == "C02") line += tr(" · %1, %2").arg(members.first().channel, members.first().sign.toLower());
            if (rule == "C05") line += " · " + field(finding, "subject");
            return line;
        }
    } else if (rule == "D02" && !selectedNodes.isEmpty()) {
        return tr("Приоритетные узлы IF — %1").arg(selectedNodes);
    }
    const auto summary = field(finding, "summary");
    return selectedNodes.isEmpty() ? summary : summary + tr(" · Узлы — %1").arg(selectedNodes);
}

QStringList overviewActions(const QJsonArray &findings, const QJsonArray &evidence, const QSet<QString> &producers,
                            const QJsonObject &context)
{
    const QStringList names{tr("Исходные данные"), tr("Узлы"), tr("Физические каналы"),
        tr("Область IF"), tr("Межгрупповая проверка")};
    struct Action { QString text; QStringList targets; };
    QList<QList<Action>> steps(names.size());
    QMap<QString, QPair<int, qsizetype>> knownActions;
    QSet<QString> peerAtSelectedTick;
    bool routeWithoutR = false;
    for (const auto &item : findings) {
        const auto finding = item.toObject();
        const auto rule = field(finding, "rule_id");
        if (rule == "D02") routeWithoutR = true;
        if (rule == "C05" && field(finding, "recommendation").startsWith("Сопоставьте доступные свидетельства групп на общем такте."))
            peerAtSelectedTick.insert(field(finding, "scope"));
        if (rule != "C02" && rule != "C03") continue;
        const auto ids = strings(finding.value("evidence_ids"));
        if (ids.isEmpty()) continue;
        const auto pair = byId(evidence, ids.first()).value("details").toObject();
        const auto tick = readTime(context.value("tick"));
        if (tick.isValid() && tick == readTime(pair.value("target_r_time")) && tick == readTime(pair.value("peer_r_time")))
            peerAtSelectedTick.insert(field(finding, "scope"));
    }
    for (const auto &item : findings) {
        const auto finding = item.toObject();
        const auto rule = field(finding, "rule_id");
        const auto scope = field(finding, "scope");
        auto action = field(finding, "recommendation");
        if (action.isEmpty()) continue;
        // The more specific action covers the same time or the same IF investigation.
        if (rule == "C01" && producers.contains(stepKey(finding)) && peerAtSelectedTick.contains(scope)) continue;
        if (rule == "I04" && routeWithoutR && action == "Опирайтесь на доступные свидетельства B и I2.") continue;
        if (rule == "S02" && producers.contains(stepKey(finding))) continue;
        const auto ids = strings(finding.value("evidence_ids"));
        const auto record = ids.isEmpty() ? QJsonObject{} : byId(evidence, ids.first());
        QString concrete;
        if (rule.startsWith('C')) concrete = peerAction(rule, record, context);
        else if (rule.startsWith('S')) concrete = spatialAction(rule, record.value("details").toObject(), context);
        else if (rule.startsWith('F')) concrete = physicalAction(rule, record);
        else if (rule.startsWith('I')) concrete = setsAction(rule, record);
        else concrete = decisionAction(rule, record.value("details").toObject(), context);
        if (!concrete.isEmpty()) action = concrete;
        const int area = rule.startsWith('C') ? 4 : rule.startsWith('S') ? 3 : rule.startsWith('F') ? 2
            : rule.startsWith('I') || rule == "D02" ? 1 : 0;
        if (!knownActions.contains(action)) {
            knownActions.insert(action, {area, steps[area].size()});
            steps[area].append(Action{action, {}});
        }
        const auto location = knownActions.value(action);
        auto &targets = steps[location.first][location.second].targets;
        if (area == 1 || area == 2) targets << strings(finding.value("priority_hosts"));
        else if (area == 4) {
            const auto ids = strings(finding.value("evidence_ids"));
            if (!ids.isEmpty()) {
                const auto peer = field(byId(evidence, ids.first()).value("details").toObject(), "peer_group");
                if (!peer.isEmpty()) {
                    if (targets.isEmpty()) targets << field(context, "group");
                    targets << peer;
                }
            }
        }
    }
    QStringList list;
    for (qsizetype i = 0; i < steps.size(); ++i) {
        QStringList actions;
        for (const auto &action : steps[i]) {
            const auto targets = priorityNodes(action.targets);
            actions << (targets.isEmpty() ? action.text : tr("%1 — %2").arg(targets, action.text));
        }
        if (!actions.isEmpty()) list << tr("%1. %2\n%3").arg(list.size() + 1).arg(names[i], actions.join(' '));
    }
    return list;
}
QString specificReason(const QJsonObject &finding, const QJsonObject &result)
{
    const auto prefix = field(finding, "subject") + " — ";
    for (const auto &reason : strings(result.value("reasons")))
        if (reason.startsWith(prefix)) return reason.mid(prefix.size());
    return {};
}

QString compactAssessment(QVBoxLayout *layout, const QJsonObject &finding, const QList<QJsonObject> &records,
                          const QStringList &priority, const QJsonObject &result)
{
    const auto rule = field(finding, "rule_id");
    auto summary = field(finding, "summary");
    auto action = field(finding, "recommendation");
    const auto context = result.value("context").toObject();
    if (rule.startsWith('S')) {
        const auto data = firstEvidence(records, "if_coverage").value("details").toObject();
        spatialTable(layout, data, context);
        const auto concrete = spatialAction(rule, data, context);
        if (!concrete.isEmpty()) action = concrete;
        if (rule == "S05") {
            summary = tr("При полном покрытии доля IF-отклонений выше внутри %1 (%2 % против %3 % снаружи).")
                .arg(field(context, "group"),
                    percent(int(data.value("positive_hosts").toArray().size()), data.value("inside_known")),
                    percent(data.value("outside_positive"), data.value("outside_known")));
        } else if (rule == "S04") {
            const auto reason = specificReason(finding, result);
            if (!reason.isEmpty()) summary += ' ' + reason;
        } else if (rule == "S01" || rule == "S03") {
            summary += ' ' + overviewResult(finding, records, {}) + '.';
        }
    } else if (rule.startsWith('F')) {
        const auto limitations = measurements(layout, records, rule);
        const auto evidence = firstEvidence(records, "physical_reference");
        const auto sourceTime = readTime(evidence.value("tick"));
        const auto data = evidence.value("details").toObject();
        if (sourceTime.isValid() && (data.contains("host") || sourceTime != readTime(context.value("tick"))))
            addText(layout, labeled(tr("Исходный такт измерений"), viewTime(evidence.value("tick"))), "expertNote");
        const auto concrete = physicalAction(rule, evidence);
        if (!concrete.isEmpty()) action = concrete;
        if (rule == "F06") {
            const auto reason = limitations.isEmpty() ? specificReason(finding, result) : limitations;
            if (!reason.isEmpty()) {
                summary = tr("Сравнение температуры и мощности недоступно — %1").arg(reason);
                if (!summary.endsWith('.')) summary += '.';
            }
            if (field(data, "availability") == "negative")
                summary = tr("R дал отрицательный результат на %1. Положительных узлов-свидетелей R для сравнения температуры и мощности нет.")
                    .arg(shortTime(context.value("tick")));
            else if (!limitations.isEmpty() && sourceTime.isValid())
                action = tr("На %1 проверьте указанный канал и его опорные данные D1. Доступные измерения можно проверить отдельно.").arg(shortTime(evidence.value("tick")));
        } else if (!data.isEmpty()) {
            QStringList positions, order;
            QMap<QString, QSet<QString>> observed;
            const auto keys = rule == "F05" ? QStringList{"psu", "gpu_power", "cpu_power"} : physicalKeys();
            for (const auto &entry : records) {
                const auto details = entry.value("details").toObject();
                for (const auto &key : keys) {
                    const auto channel = details.value(key).toObject();
                    const auto sign = field(channel, "class");
                    if (sign != "up" && sign != "down" && (sign != "within" || (key != "temperature" && key != "power"))) continue;
                    const auto position = sign == "within" ? tr("в диапазоне D1") : physicalPosition(channel);
                    const auto message = labeled(channelTitle(field(channel, "channel")), position);
                    if (!observed.contains(message)) order << message;
                    observed[message].insert(field(details, "host"));
                }
            }
            for (const auto &message : order)
                positions << tr("%1 (%2)").arg(message, tr("узлов — %1").arg(observed.value(message).size()));
            if (!positions.isEmpty()) {
                summary = positions.join(tr(", ")) + '.';
            }
        }
    } else if (rule.startsWith('C')) {
        peerTable(layout, records, rule);
        const auto record = firstEvidence(records, "peer_event");
        const auto concrete = peerAction(rule, record, context);
        if (!concrete.isEmpty()) action = concrete;
        const auto members = peerRows(records);
        if (rule == "C01") {
            summary = tr("Положительные решения совпали по времени у %1 групп (%2).")
                .arg(members.size()).arg(shortTime(context.value("tick")));
        } else if (rule == "C02" && !members.isEmpty()) {
            const auto &first = members.first();
            summary = tr("На одном исходном такте в %1 группах критерий R отметил отклонение по каналу «%2» %3. Всего узлов-свидетелей R — %4.")
                .arg(members.size()).arg(first.channel, first.sign.toLower()).arg(peerWitnesses(members).size());
        } else if (rule == "C03") {
            const auto pair = record.value("details").toObject();
            if (!peerSignature(rule, pair).isEmpty()) {
                const bool sameChannel = field(pair, "target_r_channel") == field(pair, "peer_r_channel");
                const bool sameDirection = pair.value("target_r_direction") == pair.value("peer_r_direction");
                summary = sameChannel ? tr("Такт и канал совпали, а направления отклонения противоположны.")
                    : sameDirection ? tr("Такт и направление совпали, а каналы отклонения различаются.")
                    : tr("На одном исходном такте различаются и каналы, и направления отклонения.");
                summary += ' ' + tr("Сравнение охватывает %1 групп.").arg(members.size());
            }
        } else if (rule == "C04") {
            summary = tr("На %1 решения групп совпали, но критерий R опирается на измерения разных тактов, указанных в таблице.")
                .arg(shortTime(context.value("tick")));
        } else if (rule == "C05") {
            auto reason = specificReason(finding, result);
            reason.replace("вернул Negative", tr("дал отрицательный результат"));
            reason.replace("вернул Unknown", tr("дал неопределённый результат"));
            if (!reason.isEmpty())
                summary = tr("Отклонения R на общем положительном такте несопоставимы — %1").arg(reason);
            if (!summary.endsWith('.')) summary += '.';
        }
    } else if (rule.startsWith('I')) {
        const auto record = firstEvidence(records, "r_if_sets");
        setTable(layout, record);
        const auto nodes = priorityNodes(priority);
        const auto sets = record.value("details").toObject();
        const auto concrete = setsAction(rule, record);
        if (!concrete.isEmpty()) action = concrete;
        if ((rule == "I01" || rule == "I02") && !nodes.isEmpty()) {
            summary = tr("Оба метода указали на %1.").arg(nodes);
            if (rule == "I02")
                summary += ' ' + tr("Только R отметил %1, только IF — %2.").arg(sets.value("only_r").toArray().size()).arg(sets.value("only_if").toArray().size());
        } else if (rule == "I03" && !nodes.isEmpty()) {
            summary = tr("Списки узлов различаются полностью. R отметил %1, IF — %2.").arg(nodes).arg(sets.value("if_hosts").toArray().size());
        } else if (rule == "I04") {
            if (field(sets, "availability") == "negative")
                summary = tr("Критерий R дал отрицательный результат, поэтому узлов R для сопоставления нет.");
            else if (const auto reason = specificReason(finding, result); !reason.isEmpty()) summary = reason;
        }
    } else if (rule == "D01" || rule == "D02" || rule == "D04") {
        const auto data = firstEvidence(records, "decision").value("details").toObject();
        decisionTable(layout, data);
        const auto nodes = priorityNodes(priority);
        if (rule == "D01") {
            QStringList earlier;
            for (const auto &criterion : {QStringLiteral("R"), QStringLiteral("B"), QStringLiteral("I2")}) {
                const auto item = data.value(criterion.toLower()).toObject();
                const auto witness = item.value("witness_time");
                const auto age = readTime(witness).secsTo(readTime(context.value("tick")));
                if (field(item, "state") == "positive" && readTime(witness).isValid() && age > 0)
                    earlier << tr("%1 — %2 (%3 с до решения)").arg(criterion, shortTime(witness)).arg(age);
            }
            if (!earlier.isEmpty())
                summary = tr("Решение на %1 использовало более ранние свидетельства (%2). Окно δ — %3 с.")
                    .arg(shortTime(context.value("tick")), earlier.join(tr(", ")), counted(context.value("delta_seconds")));
        } else if (rule == "D02" && !nodes.isEmpty()) {
            action = tr("Проверьте %1 по IF на %2, затем проверьте свидетельство B на %3.")
                .arg(nodes, shortTime(data.value("i2").toObject().value("witness_time")), shortTime(data.value("b").toObject().value("witness_time")));
        }
    } else if (rule == "D03") {
        const auto reason = specificReason(finding, result);
        if (!reason.isEmpty()) {
            summary = tr("Решение детектора осталось неопределённым — %1").arg(reason);
            if (!summary.endsWith('.')) summary += '.';
        }
    }
    return QStringList{summary, action}.join(' ').trimmed();
}

QString technicalText(const QJsonArray &trace, const QList<qsizetype> &ordered, const QJsonArray &sources,
                      const QStringList &extraSources = {})
{
    QStringList text;
    QStringList references = extraSources;
    for (auto index : ordered) {
        const auto step = trace[index].toObject();
        const auto ids = strings(step.value("source_ids"));
        references << ids;
        QStringList conditions;
        for (const auto &item : step.value("checks").toArray()) {
            const auto check = item.toObject();
            auto line = tr("%1 · ожидалось %2 · получено %3 · %4").arg(field(check, "fact"),
                field(check, "expected"), field(check, "actual"),
                check.value("passed").toBool() ? tr("выполнено") : tr("не выполнено"));
            const auto producer = field(check, "producer");
            if (!producer.isEmpty()) line += tr(" · получено по %1").arg(producer);
            conditions << line;
        }
        auto heading = tr("%1 · %2 · приоритет %3").arg(field(step, "rule_id"), field(step, "scope"))
            .arg(step.value("priority").toInt());
        if (step.value("alternative").isDouble()) heading += tr(" · ветвь OR %1").arg(step.value("alternative").toInt());
        text << tr("%1\n%2\n⇒ %3 = %4\nКонфликтное множество · %5\nСвидетельства · %6\nОснования · %7")
                    .arg(heading, conditions.join("\n"), field(step, "fact"), field(step, "value"),
                        strings(step.value("conflict_set")).join(", "), strings(step.value("evidence_ids")).join(", "), ids.join(", "));
    }
    references.removeDuplicates();
    for (const auto &id : references) {
        const auto source = byId(sources, id);
        if (!source.isEmpty()) text << tr("%1 · %2\n%3").arg(id, field(source, "statement"), field(source, "reference"));
    }
    return text.join("\n\n");
}

QString detailAudit(const QJsonObject &result, const QList<qsizetype> &ordered,
                    const QList<qsizetype> &related, const QList<QJsonObject> &evidence)
{
    QStringList blocks;
    if (!ordered.isEmpty()) blocks << tr("Трасса вывода")
        << technicalText(result.value("trace").toArray(), ordered, result.value("sources").toArray());
    if (!evidence.isEmpty()) blocks << tr("Исходные свидетельства");
    for (const auto &record : evidence) {
        auto entry = evidenceContext(record) + "\n" + field(record, "summary");
        const auto details = record.value("details");
        if (details.isObject()) entry += '\n' + QString::fromUtf8(QJsonDocument(details.toObject()).toJson(QJsonDocument::Indented)).trimmed();
        else if (details.isArray()) entry += '\n' + QString::fromUtf8(QJsonDocument(details.toArray()).toJson(QJsonDocument::Indented)).trimmed();
        else if (!details.isUndefined() && !details.isNull())
            entry += '\n' + QString::fromUtf8(QJsonDocument(QJsonArray{details}).toJson(QJsonDocument::Compact));
        blocks << entry;
    }
    const auto findings = result.value("findings").toArray();
    blocks << tr("Заключения правил и рекомендации");
    for (auto index : related) {
        const auto item = findings[index].toObject();
        QStringList lines{tr("%1 · %2").arg(field(item, "rule_id"), field(item, "scope")),
            field(item, "summary"), field(item, "recommendation")};
        const auto why = specificReason(item, result);
        if (!why.isEmpty()) lines << why;
        const auto priority = strings(item.value("priority_hosts"));
        if (!priority.isEmpty()) lines << tr("Приоритетные узлы · %1").arg(priority.join(", "));
        blocks << lines.join('\n');
    }
    return blocks.join("\n\n");
}

QString contextLabel(const QJsonObject &context)
{
    auto text = tr("Группа %1 · %2").arg(field(context, "group"), viewTime(context.value("tick")));
    if (context.value("delta_seconds").isDouble()) text += tr(" · δ = %1 с").arg(context.value("delta_seconds").toInt());
    return text;
}

} // namespace


ExpertConclusion::ExpertConclusion(QWidget *parent) : QDialog(parent)
{
    setObjectName("expertConclusion");
    setWindowTitle(tr("Экспертное заключение"));
    resize(880, 735);
    setMinimumSize(500, 360);
    setStyleSheet(QStringLiteral(R"(
        QDialog#expertConclusion, QScrollArea#expertOverview, QScrollArea#expertDetail, QWidget#expertPageBody { background:#fff; }
        QLabel { color:#172b43; font-size:14px; }
        QLabel#expertTitle { font-size:23px; font-weight:700; }
        QLabel#expertSection { font-size:16px; font-weight:700; }
        QLabel#expertSubheading { font-size:14px; font-weight:700; }
        QLabel#expertContext, QLabel#expertNote { color:#52647a; font-size:13px; }
        QLabel#expertSituation { font-size:14px; }
        QLabel#expertReasons { padding:9px 10px; background:#fff4e8; color:#874018; border-radius:5px; }
        QLabel#expertStatus { padding:5px 9px; border-radius:5px; background:#edf1f5; color:#52647a; font-size:12px; font-weight:700; }
        QLabel#expertStatus[category="positive"] { background:#fff0e5; color:#994317; }
        QFrame#expertDivider { background:#dce4ec; border:0; }
        QLabel#expertAction { border-left:3px solid #285db6; padding-left:12px; }
        QPushButton[expertButton] { color:#285db6; background:#fff; border:1px solid #aebfda; border-radius:6px; min-height:32px; font-weight:600; padding:2px 12px; }
        QPushButton[expertButton]:hover { background:#edf3fd; }
        QPushButton[expertButton]:focus { border:2px solid #5b86ce; padding:1px 11px; }
        QPushButton[expertButton="link"] { border-color:transparent; background:transparent; padding-left:4px; padding-right:4px; text-align:left; }
        QPushButton[expertButton="link"]:focus { border-color:#5b86ce; padding-left:3px; padding-right:3px; }
        QPushButton[expertButton="close"] { color:white; background:#285db6; border-color:#285db6; padding-left:22px; padding-right:22px; }
        QPushButton[expertButton="close"]:hover { background:#204d99; }
        QPushButton[expertButton="close"]:focus { border-color:#89b5fb; padding-left:21px; padding-right:21px; }
        QTableView#expertEvidenceTable { border:1px solid #dce4ec; border-radius:3px; }
        QTableView#expertEvidenceTable::item { border-bottom:1px solid #e8edf2; padding:3px 6px; }
        QTableView#expertEvidenceTable QHeaderView::section { background:#f3f5f8; color:#52647a; padding:5px 6px; font-size:12px; border:0; }
        QPlainTextEdit { background:#f3f5f8; border:1px solid #dce4ec; padding:5px; font-size:12px; }
    )"));

    auto *layout = new QVBoxLayout(this);
    layout->setContentsMargins(0, 0, 0, 0);
    layout->setSpacing(0);
    auto *header = new QWidget;
    auto *headerLayout = new QVBoxLayout(header);
    headerLayout->setContentsMargins(26, 17, 26, 14);
    headerLayout->setSpacing(4);
    back_ = button(tr("← Назад к списку выводов"), "expertBack", "link");
    headerLayout->addWidget(back_, 0, Qt::AlignLeft);
    back_->hide();
    auto *heading = new QHBoxLayout;
    title_ = label(tr("Экспертное заключение"), "expertTitle");
    heading->addWidget(title_, 1);
    status_ = label({}, "expertStatus");
    status_->setSizePolicy(QSizePolicy::Minimum, QSizePolicy::Preferred);
    status_->setWordWrap(false);
    status_->hide();
    heading->addWidget(status_, 0, Qt::AlignTop);
    headerLayout->addLayout(heading);
    context_ = label({}, "expertContext");
    headerLayout->addWidget(context_);
    layout->addWidget(header);
    divider(layout);

    pages_ = new QStackedWidget;
    pages_->setObjectName("expertPages");
    overview_ = scrollPage(pages_, overviewScroll_, "expertOverview");
    detail_ = scrollPage(pages_, detailScroll_, "expertDetail");
    detail_->setSpacing(7);
    situation_ = label({}, "expertSituation");
    overview_->addWidget(situation_);
    layout->addWidget(pages_, 1);

    divider(layout);
    auto *footer = new QWidget;
    auto *footerLayout = new QHBoxLayout(footer);
    footerLayout->setContentsMargins(26, 10, 26, 10);
    auto *close = button(tr("Закрыть"), "expertClose", "close");
    footerLayout->addStretch();
    footerLayout->addWidget(close);
    layout->addWidget(footer);
    connect(close, &QPushButton::clicked, this, &QDialog::reject);
    connect(back_, &QPushButton::clicked, this, &ExpertConclusion::showOverview);
    connect(this, &QDialog::finished, this, [this] {
        ++generation_;
        client_.cancel();
    });
}

void ExpertConclusion::showEvent(QShowEvent *event)
{
    QDialog::showEvent(event);
    const auto available = screen()->availableGeometry().size() - QSize(36, 68);
    if (width() > available.width() || height() > available.height())
        resize(size().boundedTo(available));
}

void ExpertConclusion::request(const QUrl &base, const QString &execution, const QString &group,
                               const QDateTime &tick, const QString &event)
{
    const auto requestId = ++generation_;
    client_.cancel();
    result_ = {};
    groups_.clear();
    origin_.clear();
    savedScroll_ = 0;
    currentDetail_ = -1;
    showOverview();
    clear(detail_);
    while (overview_->count() > 1) {
        auto *item = overview_->takeAt(1);
        delete item->widget();
        delete item;
    }
    status_->hide();
    context_->setText(tr("Группа %1 · %2").arg(group, timeText(tick)));
    situation_->setText(tr("Выполняется экспертный вывод…"));
    if (!MasterClient::validUrl(base) || !MasterClient::validExecution(execution) || group.isEmpty() || !tick.isValid()) {
        situation_->setText(tr("Невозможно определить адрес сервиса, запуск, группу или такт."));
        return;
    }
    QUrlQuery query;
    query.addQueryItem("execution_id", execution);
    query.addQueryItem("group_id", group);
    query.addQueryItem("tick", tick.toUTC().toString(Qt::ISODate));
    if (!event.isEmpty()) query.addQueryItem("event_id", event);
    client_.get(base, "/v1/knowledge/conclusion", query, true,
                [this, requestId, execution, group, tick, event](const HttpResult &reply) {
        if (requestId != generation_) return;
        if (!reply.ok()) {
            if (reply.status == 400)
                situation_->setText(tr("Выбранный такт не входит в окно запуска или события."));
            else if (reply.status == 404)
                situation_->setText(tr("Запуск, группа или событие не найдены в этом источнике результатов."));
            else
                situation_->setText(tr("Экспертный сервис временно недоступен. %1").arg(reply.error));
            return;
        }
        const auto result = reply.json.object();
        const auto context = result.value("context").toObject();
        if (field(context, "execution_id") != execution || field(context, "group") != group ||
            readTime(context.value("tick")) != tick || (!event.isEmpty() && field(context, "event_id") != event) ||
            field(result, "rules_version").isEmpty() || field(result, "situation").isEmpty()) {
            situation_->setText(tr("Получено заключение с несовместимым контекстом."));
            return;
        }
        display(result);
    });
}

void ExpertConclusion::display(const QJsonObject &result)
{
    result_ = result;
    const auto context = result.value("context").toObject();
    context_->setText(contextLabel(context));
    situation_->setText(field(result, "situation"));
    const auto vote = field(context, "vote");
    status_->setProperty("category", vote);
    status_->setText(vote == "positive" ? tr("Аномалия") : vote == "negative" ? tr("Нет подтверждения")
        : vote == "unknown" ? tr("Неопределённый итог") : tr("Такт недоступен"));
    status_->style()->unpolish(status_);
    status_->style()->polish(status_);
    status_->setVisible(!vote.isEmpty() || field(result, "status") == "unpublished");

    const auto reasons = strings(result.value("reasons"));
    if (!reasons.isEmpty()) addText(overview_, reasons.join("\n"), "expertReasons");

    const auto findings = result.value("findings").toArray();
    const auto evidence = result.value("evidence").toArray();
    const auto trace = result.value("trace").toArray();
    const auto sources = result.value("sources").toArray();
    QSet<QString> producerFindings, findingKeys, usedEvidence, usedSources;
    QList<qsizetype> allFindings;
    for (qsizetype index = 0; index < findings.size(); ++index) {
        const auto finding = findings[index].toObject();
        findingKeys.insert(stepKey(finding));
        allFindings << index;
        for (const auto &id : strings(finding.value("evidence_ids"))) usedEvidence.insert(id);
    }
    const auto allSteps = stepsFor(trace, findingKeys);
    for (auto index : allSteps) {
        const auto step = trace[index].toObject();
        for (const auto &check : step.value("checks").toArray()) {
            const auto producer = field(check.toObject(), "producer");
            if (!producer.isEmpty()) producerFindings.insert(stepKey(field(step, "scope"), producer));
        }
        for (const auto &id : strings(step.value("evidence_ids"))) usedEvidence.insert(id);
        for (const auto &id : strings(step.value("source_ids"))) usedSources.insert(id);
    }

    QMap<QString, qsizetype> grouped;
    for (auto index : allFindings) {
        const auto finding = findings[index].toObject();
        if (producerFindings.contains(stepKey(finding))) continue;
        const auto rule = field(finding, "rule_id");
        const auto ids = strings(finding.value("evidence_ids"));
        const auto record = ids.isEmpty() ? QJsonObject{} : byId(evidence, ids.first());
        const auto fields = record.value("details").toObject();
        const auto key = rule.startsWith('C') ? peerSignature(rule, fields) : physicalSignature(rule, record);
        const auto title = findingTitle(finding, fields);
        if (!key.isEmpty() && grouped.contains(key)) {
            groups_[grouped.value(key)].findings << index;
        } else {
            if (!key.isEmpty()) grouped.insert(key, groups_.size());
            groups_ << FindingGroup{{index}, title, {}};
        }
    }

    if (!groups_.isEmpty()) {
        addText(overview_, tr("Выводы по событию"), "expertSection");
        divider(overview_);
    }
    for (qsizetype index = 0; index < groups_.size(); ++index) {
        auto &group = groups_[index];
        const auto first = findings[group.findings.first()].toObject();
        QStringList priority;
        for (auto member : group.findings) priority << strings(findings[member].toObject().value("priority_hosts"));
        group.summary = overviewResult(first, findingEvidence(findings, group.findings, evidence), priority);

        auto *row = new QWidget;
        auto *line = new QHBoxLayout(row);
        line->setContentsMargins(0, 2, 0, 2);
        line->setSpacing(14);
        auto *copy = new QVBoxLayout;
        copy->setSpacing(3);
        addText(copy, group.title, "expertSubheading");
        addText(copy, group.summary, "expertNote");
        line->addLayout(copy, 1);
        auto *more = button(tr("Подробнее →"), "expertMore", "outline");
        more->setAccessibleName(tr("Подробнее: %1").arg(group.title));
        line->addWidget(more);
        overview_->addWidget(row);
        divider(overview_);
        connect(more, &QPushButton::clicked, this, [this, index, more] { showDetail(index, more); });
    }

    const auto actions = overviewActions(findings, evidence, producerFindings, context);
    if (!actions.isEmpty()) {
        addText(overview_, tr("Порядок проверки"), "expertSection");
        for (const auto &action : actions) addText(overview_, action, "expertAction");
    }
    if (vote == "positive")
        addText(overview_, tr("Физическая причина аномалии не установлена."), "expertNote");

    auto *runButton = button(tr("▸ Сведения о запуске"), "expertRunInfo", "link");
    runButton->setCheckable(true);
    overview_->addWidget(runButton, 0, Qt::AlignLeft);
    auto *runInfo = new QWidget;
    auto *runLayout = new QVBoxLayout(runInfo);
    runLayout->setContentsMargins(0, 0, 0, 0);
    const QList<std::pair<QString, QString>> identifiers{
        {tr("Execution ID"), field(context, "execution_id")}, {tr("Run ID"), field(context, "run_id")},
        {tr("Event ID"), field(context, "event_id")}, {tr("Версия знаний"), field(result, "rules_version")},
        {tr("Обнаружено"), viewTime(context.value("event_detected"))},
        {tr("Последний положительный такт"), viewTime(context.value("event_last_positive"))},
        {tr("Закрыто"), viewTime(context.value("event_closed"))},
    };
    for (const auto &[name, value] : identifiers)
        if (!value.isEmpty()) addText(runLayout, tr("%1 · %2").arg(name, value), "expertNote");
    for (const auto &item : evidence) {
        const auto record = item.toObject();
        if (!usedEvidence.contains(field(record, "id")))
            addText(runLayout, evidenceContext(record) + "\n" + field(record, "summary"), "expertNote");
    }
    QList<qsizetype> contextSteps;
    for (qsizetype index = 0; index < trace.size(); ++index)
        if (!allSteps.contains(index)) contextSteps << index;
    QStringList contextSources;
    for (const auto &item : sources) {
        const auto id = field(item.toObject(), "id");
        if (!usedSources.contains(id)) contextSources << id;
    }
    addText(runLayout, technicalText(trace, contextSteps, sources, contextSources), "expertNote");
    runInfo->hide();
    overview_->addWidget(runInfo);
    connect(runButton, &QPushButton::toggled, runInfo, [runInfo, runButton](bool shown) {
        runButton->setText(shown ? tr("▾ Сведения о запуске") : tr("▸ Сведения о запуске"));
        runInfo->setVisible(shown);
    });
}


void ExpertConclusion::showOverview()
{
    title_->setText(tr("Экспертное заключение"));
    back_->hide();
    pages_->setCurrentWidget(overviewScroll_);
    if (origin_) origin_->setFocus(Qt::OtherFocusReason);
    overviewScroll_->verticalScrollBar()->setValue(savedScroll_);
}

void ExpertConclusion::showDetail(qsizetype index, QPushButton *origin)
{
    savedScroll_ = overviewScroll_->verticalScrollBar()->value();
    origin_ = origin;
    const auto &group = groups_[index];
    title_->setText(group.title);
    back_->show();
    if (index != currentDetail_) {
        currentDetail_ = index;
        clear(detail_);
        const auto findings = result_.value("findings").toArray();
        const auto evidence = result_.value("evidence").toArray();
        const auto trace = result_.value("trace").toArray();
        QSet<QString> selected, selectedEvidence, traceKeys;
        for (auto member : group.findings) selected.insert(stepKey(findings[member].toObject()));
        auto ordered = stepsFor(trace, selected);
        for (auto step : ordered) {
            const auto entry = trace[step].toObject();
            traceKeys.insert(stepKey(entry));
            for (const auto &id : strings(entry.value("evidence_ids"))) selectedEvidence.insert(id);
        }
        QList<qsizetype> related;
        for (qsizetype i = 0; i < findings.size(); ++i) {
            const auto finding = findings[i].toObject();
            const auto key = stepKey(finding);
            if (!selected.contains(key) && !traceKeys.contains(key)) continue;
            related << i;
            for (const auto &id : strings(finding.value("evidence_ids"))) selectedEvidence.insert(id);
        }
        QList<QJsonObject> records;
        for (const auto &item : evidence) {
            const auto record = item.toObject();
            if (selectedEvidence.contains(field(record, "id"))) records << record;
        }

        const auto finding = findings[group.findings.first()].toObject();
        QStringList priority;
        for (auto member : group.findings) priority << strings(findings[member].toObject().value("priority_hosts"));
        const auto assessment = compactAssessment(detail_, finding, records, priority, result_);
        addText(detail_, tr("Вывод и рекомендация"), "expertSection");
        addText(detail_, assessment, "expertAssessment");
        divider(detail_);

        auto *toggle = button(tr("▸ Технические подробности"), "expertTechnical", "outline");
        toggle->setAccessibleName(tr("Технические подробности"));
        toggle->setCheckable(true);
        detail_->addWidget(toggle, 0, Qt::AlignLeft);
        auto *raw = new QPlainTextEdit;
        raw->setObjectName("expertTrace");
        raw->setAccessibleName(tr("Полная трасса вывода и исходные свидетельства"));
        raw->setReadOnly(true);
        raw->setLineWrapMode(QPlainTextEdit::WidgetWidth);
        raw->setWordWrapMode(QTextOption::WrapAtWordBoundaryOrAnywhere);
        raw->setFixedHeight(qBound(110, detailScroll_->viewport()->height() / 2, 245));
        raw->hide();
        detail_->addWidget(raw);
        connect(toggle, &QPushButton::toggled, raw, [this, toggle, raw, ordered, related, records](bool expanded) {
            if (expanded && raw->document()->isEmpty())
                raw->setPlainText(detailAudit(result_, ordered, related, records));
            toggle->setText(expanded ? tr("▾ Технические подробности") : tr("▸ Технические подробности"));
            raw->setVisible(expanded);
            if (expanded) QTimer::singleShot(0, raw, [this, raw] {
                if (raw->isVisible()) detailScroll_->verticalScrollBar()->setValue(detailScroll_->verticalScrollBar()->maximum());
            });
        });
    }
    pages_->setCurrentWidget(detailScroll_);
    detailScroll_->verticalScrollBar()->setValue(0);
    back_->setFocus(Qt::OtherFocusReason);
}
