#pragma once

#include "api/masterclient.h"
#include <QDateTime>
#include <QDialog>
#include <QJsonObject>
#include <QPointer>

class QLabel;
class QPushButton;
class QScrollArea;
class QStackedWidget;
class QVBoxLayout;
class QShowEvent;

class ExpertConclusion final : public QDialog {
    Q_OBJECT
public:
    explicit ExpertConclusion(QWidget *parent = nullptr);
    void request(const QUrl &base, const QString &execution, const QString &group,
                 const QDateTime &tick, const QString &event = {});

private:
    void display(const QJsonObject &result);
    void showDetail(qsizetype index, QPushButton *origin);
    void showOverview();
    void showEvent(QShowEvent *event) override;

    struct FindingGroup {
        QList<qsizetype> findings;
        QString title;
        QString summary;
    };

    MasterClient client_;
    quint64 generation_ = 0;
    QJsonObject result_;
    QList<FindingGroup> groups_;
    QPointer<QPushButton> origin_;
    int savedScroll_ = 0;
    qsizetype currentDetail_ = -1;
    QLabel *title_;
    QLabel *context_;
    QLabel *status_;
    QLabel *situation_;
    QPushButton *back_;
    QStackedWidget *pages_;
    QScrollArea *overviewScroll_;
    QScrollArea *detailScroll_;
    QVBoxLayout *overview_;
    QVBoxLayout *detail_;
};
